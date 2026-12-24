"""Run and watch the whole stack.

systemd is the supervisor: it starts each piece and restarts one that
crashes. This module is the front door to it (`rat up/down/restart/logs`)
and adds what systemd cannot know: whether a piece that is still running is
actually doing its job (`rat health`, run every minute by rat-health.timer
with --fix to restart what is stuck).
"""

import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

# piece -> unit, per broker backend. Order is start order; stop is reversed.
PIECES = {
    "iggy": {"broker": "rat-iggy.service",
             "producers": "rat-producers.service",
             "engine": "rat-engine.service"},
    "kafka": {"broker": "rat-kafka.service",
              "hdfs": "rat-hdfs.service",
              "hive": "rat-hive.service",
              "producers": "rat-producers.service",
              "engine": "rat-spark.service"},
}
WATCHDOG = "rat-health.timer"
# Longest gap between two health runs that still counts as watching the same wait.
MAX_WATCH_GAP_S = 600


def env_file() -> Path:
    override = os.environ.get("RAT_ENV_FILE")
    if override:
        return Path(override)
    config = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    return Path(config) / "rat" / "env"


def load_env_file(path=None, environ=None) -> list[str]:
    """Apply KEY=VALUE lines of the services' env file to this process, for
    keys not already set, so `rat status` in a shell sees the same broker and
    paths as the units. Returns the keys it set."""
    environ = os.environ if environ is None else environ
    path = env_file() if path is None else Path(path)
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return []
    applied = []
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key and key not in environ:
            environ[key] = value
            applied.append(key)
    return applied


def pieces(backend: str) -> dict:
    return PIECES[backend]


def _systemctl(*args, run=subprocess.run):
    return run(["systemctl", "--user", *args], capture_output=True, text=True, check=False)


def unit_state(unit, run=subprocess.run) -> str:
    """active / inactive / failed / activating / crash-looping / not-installed
    / unknown."""
    try:
        shown = _systemctl("show", unit, "--property=LoadState,ActiveState,SubState", run=run)
    except OSError:
        return "unknown"
    props = dict(line.split("=", 1) for line in shown.stdout.splitlines() if "=" in line)
    if props.get("LoadState") == "not-found":
        return "not-installed"
    if props.get("SubState", "").startswith("auto-restart"):
        # ActiveState says "activating", but the process just died and systemd
        # is waiting out RestartSec before the next attempt.
        return "crash-looping"
    return props.get("ActiveState") or "unknown"


# -- holds: pieces stopped on purpose -----------------------------------------
# A file of its own: a health run that is already under way rewrites its state
# file when it ends, which would lose a hold written in the meantime.

def _hold_path() -> Path:
    return State().path.with_name("held.json")


def held() -> set:
    """Pieces `rat down <piece>` stopped, which the watchdog must leave alone."""
    try:
        data = json.loads(_hold_path().read_text())
    except (OSError, ValueError):
        return set()
    return {n for n in data if isinstance(n, str)} if isinstance(data, list) else set()


def _set_held(names):
    if names == held():
        return
    path = _hold_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(sorted(names)))
    os.replace(tmp, path)


def respect_holds(checks) -> list:
    """Turn the failures of deliberately stopped pieces into warnings that
    --fix does not act on. A held piece that is active again was started some
    other way, so its hold is over."""
    holding = held()
    running = {c["name"].removeprefix("service:") for c in checks
               if c["name"].startswith("service:") and c["status"] == "ok"}
    if holding & running:
        holding -= running
        _set_held(holding)
    for c in checks:
        if c["piece"] in holding:
            c["detail"] += f" (stopped by `rat down {c['piece']}`)"
            c["status"], c["piece"] = "warn", None
    return checks


def control(action, backend, only=None, run=subprocess.run, out=print) -> int:
    """up / down / restart for the whole stack or one piece."""
    table = pieces(backend)
    if only is not None and only not in table:
        out(f"unknown piece {only!r}; choose from: {' '.join(table)}")
        return 2
    names = [only] if only else list(table)
    if action == "down":
        names.reverse()
    missing = [table[n] for n in names if unit_state(table[n], run) == "not-installed"]
    if missing:
        out(f"not installed: {' '.join(missing)}")
        out(f"run: ./deploy/install.sh --broker {backend}")
        return 1
    verb = {"up": "start", "down": "stop", "restart": "restart"}[action]
    # One piece down: the watchdog keeps running for the others, so tell it.
    # The whole stack down stops the watchdog itself, below.
    _set_held(held() | set(names) if only and action == "down" else held() - set(names))
    failed = 0
    for name in names:
        result = _systemctl(verb, table[name], run=run)
        ok = result.returncode == 0
        failed += not ok
        out(f"{verb:<8} {name:<10} {table[name]:<24} "
            f"{'ok' if ok else 'FAILED ' + result.stderr.strip()}")
    if only is None and unit_state(WATCHDOG, run) != "not-installed":
        # the watchdog would restart what `down` just stopped
        result = _systemctl("stop" if action == "down" else "start", WATCHDOG, run=run)
        out(f"{'stop' if action == 'down' else 'start':<8} {'watchdog':<10} {WATCHDOG:<24} "
            f"{'ok' if result.returncode == 0 else 'FAILED ' + result.stderr.strip()}")
    return 1 if failed else 0


def logs_command(backend, only=None, lines=50, follow=False) -> list[str]:
    table = pieces(backend)
    if only is not None and only not in table:
        raise ValueError(f"unknown piece {only!r}; choose from: {' '.join(table)}")
    cmd = ["journalctl", "--user", "--no-pager", "-n", str(lines)]
    for name in ([only] if only else table):
        cmd += ["-u", table[name]]
    if follow:
        cmd.append("-f")
    return cmd


def engine_binary() -> str | None:
    """rat-rs: $RAT_ENGINE_BIN, the repo's release build, or PATH."""
    explicit = os.environ.get("RAT_ENGINE_BIN")
    if explicit:
        return explicit
    roots = [os.environ.get("RAT_ROOT"), Path(__file__).resolve().parents[2]]
    for root in roots:
        if root and (Path(root) / "target/release/rat-rs").is_file():
            return str(Path(root) / "target/release/rat-rs")
    return shutil.which("rat-rs")


# -- heartbeat (written by `rat run`, read by health) -------------------------

def heartbeat_path() -> Path:
    explicit = os.environ.get("RAT_HEARTBEAT")
    if explicit:
        return Path(explicit)
    return Path(os.environ.get("RAT_CURSOR_DB", "rat-cursors.db") + ".heartbeat")


class Heartbeat:
    """Proof that the producer loop is turning, plus each source's last
    result. Cursors cannot tell this: a quiet feed leaves its cursor old."""

    def __init__(self, path=None, clock=time.time):
        self.path = Path(path) if path is not None else heartbeat_path()
        self.clock = clock
        self.sources = {}

    def __call__(self, source=None, error=None):
        now_ms = int(self.clock() * 1000)
        if source is not None:
            entry = self.sources.setdefault(source, {"ok_ms": None, "error": None,
                                                     "error_ms": None, "failures": 0})
            if error is None:
                entry.update(ok_ms=now_ms, error=None, failures=0)
            else:
                entry.update(error=str(error)[:300], error_ms=now_ms,
                             failures=entry["failures"] + 1)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(json.dumps({"ts_ms": now_ms, "pid": os.getpid(),
                                       "sources": self.sources}))
            os.replace(tmp, self.path)
        except OSError:
            pass  # a heartbeat must never stop the producers

    def forget(self, live):
        self.sources = {k: v for k, v in self.sources.items() if k in live}


def read_heartbeat(path=None):
    try:
        data = json.loads((Path(path) if path else heartbeat_path()).read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


# -- health -------------------------------------------------------------------

def _check(name, status, detail, piece=None, **extra):
    """status: ok | warn | fail. `piece` names what --fix may restart."""
    return {"name": name, "status": status, "detail": detail, "piece": piece, **extra}


def find_checkpoint(checkpoint_dir):
    """rat-rs checkpoint.json: in the dir itself or in <dir>/rat-rs."""
    root = Path(checkpoint_dir)
    for candidate in (root / "checkpoint.json", root / "rat-rs" / "checkpoint.json"):
        if candidate.is_file():
            return candidate
    return None


def engine_reads(topic) -> bool:
    """The engine's own topic selection: same variables, same defaults."""
    include = os.environ.get("RAT_IGGY_TOPIC_PATTERN", r"events\..*")
    exclude = os.environ.get("RAT_IGGY_TOPIC_EXCLUDE", r"\.dlq$")
    return (re.fullmatch(include, topic) is not None
            and not (exclude and re.search(exclude, topic)))


def engine_lag(client, offsets):
    """(lag, ahead): messages the broker holds past the engine's committed
    offsets, and the partitions whose committed offset is past the broker's
    newest message. The latter only happens when the broker lost its data; the
    engine then skips everything until the offsets catch up."""
    lag, ahead = 0, []
    for topic in client.topics():
        if not engine_reads(topic):
            continue
        known = offsets.get(topic) or {}
        for part in (client.get_topic(topic) or {}).get("partitions") or []:
            if not part.get("messages_count"):
                continue
            end = int(part.get("current_offset") or 0) + 1
            behind = end - int(known.get(str(part["id"]), 0))
            lag += max(0, behind)
            if behind < 0:
                ahead.append(f"{topic}/{part['id']}")
    return lag, ahead


def check_units(backend, run=subprocess.run):
    out = []
    for name, unit in pieces(backend).items():
        state = unit_state(unit, run)
        if state == "active":
            out.append(_check(f"service:{name}", "ok", f"{unit} active"))
        elif state == "not-installed":
            out.append(_check(f"service:{name}", "warn",
                              f"{unit} not installed (./deploy/install.sh); "
                              "nothing restarts this piece if it stops"))
        elif state == "crash-looping":
            # no piece: systemd is already restarting it, and that is not helping
            out.append(_check(f"service:{name}", "fail",
                              f"{unit} keeps exiting; see: rat logs {name}"))
        elif state in ("activating", "reloading", "deactivating"):
            out.append(_check(f"service:{name}", "warn", f"{unit} {state}"))
        else:
            out.append(_check(f"service:{name}", "fail", f"{unit} {state}", piece=name))
    return out


def _waited_s(memory, batch, now_ms) -> float:
    """How long input has been waiting without a commit, across health runs."""
    seen_ms = memory.get("seen_ms", 0)
    if (memory.get("batch") != batch or "since_ms" not in memory
            or now_ms - seen_ms > MAX_WATCH_GAP_S * 1000):
        memory.update(batch=batch, since_ms=now_ms)
    memory["seen_ms"] = now_ms
    return (now_ms - memory["since_ms"]) / 1000


def check_engine(client, checkpoint_dir, now_ms, stall_s, memory):
    """The engine is stuck when input keeps waiting and no batch is committed.
    The checkpoint's age alone cannot tell: it is just as old after a quiet
    spell, and then the first new message is unread for a moment. `memory` (a
    dict kept between health runs) records since when input has been waiting."""
    path = find_checkpoint(checkpoint_dir)
    if path is None:
        return _check("engine:progress", "warn",
                      f"no engine checkpoint under {checkpoint_dir} yet")
    try:
        checkpoint = json.loads(path.read_text())
        age_s = (now_ms - path.stat().st_mtime * 1000) / 1000
    except (OSError, ValueError) as err:
        return _check("engine:progress", "warn", f"cannot read {path}: {err}")
    position = checkpoint.get("position")
    offsets = (position.get("iggy") or {}).get("offsets") if isinstance(position, dict) else None
    counters = (checkpoint.get("engine") or {}).get("counters") or {}
    extra = {"batch": checkpoint.get("batch_id"), "commit_age_s": round(age_s),
             "late_dropped": counters.get("late_dropped", 0),
             "rejected": sum(v for v in (checkpoint.get("rejects") or {}).values()
                             if isinstance(v, int))}
    if offsets is None:
        return _check("engine:progress", "ok", f"batch {extra['batch']} (not an Iggy input)",
                      **extra)
    lag, ahead = engine_lag(client, offsets)
    extra["lag"] = lag
    if ahead:
        # no piece: a restart resumes from the same offsets
        return _check("engine:progress", "fail",
                      f"checkpoint is past the end of {', '.join(ahead)}: the broker lost its "
                      "data, and new events are skipped until the offsets catch up", **extra)
    if not lag:
        memory.clear()
    else:
        waited_s = _waited_s(memory, extra["batch"], now_ms)
        if waited_s > stall_s:
            return _check("engine:progress", "fail",
                          f"{lag} messages unread and no commit for {round(waited_s)}s",
                          piece="engine", **extra)
    return _check("engine:progress", "ok",
                  f"batch {extra['batch']}, lag {lag}, last commit {round(age_s)}s ago", **extra)


def check_producers(heartbeat, intervals_s, now_ms, min_stall_s):
    if heartbeat is None:
        return [_check("producers:loop", "warn", "no heartbeat yet (is `rat run` running?)")]
    age_s = (now_ms - heartbeat.get("ts_ms", 0)) / 1000
    # a slow source can hold one cycle for minutes: allow for it
    limit = max(min_stall_s, 3 * min(intervals_s, default=0))
    out = []
    if age_s > limit:
        out.append(_check("producers:loop", "fail",
                          f"no heartbeat for {round(age_s)}s (limit {round(limit)}s)",
                          piece="producers", heartbeat_age_s=round(age_s)))
    else:
        out.append(_check("producers:loop", "ok", f"heartbeat {round(age_s)}s ago",
                          heartbeat_age_s=round(age_s)))
    for name, entry in sorted((heartbeat.get("sources") or {}).items()):
        if entry.get("error"):
            out.append(_check(f"source:{name}", "warn",
                              f"failing ({entry.get('failures', 1)}x in a row): {entry['error']}",
                              failures=entry.get("failures", 1)))
    return out


def check_dlq(depths, previous):
    out = []
    for topic, depth in sorted((depths or {}).items()):
        before = (previous or {}).get(topic)
        if before is not None and depth > before:
            out.append(_check(f"dlq:{topic}", "warn",
                              f"grew {before} -> {depth} since the last check", depth=depth))
    return out


def check_spool(spool_dir):
    try:
        size = sum(p.stat().st_size for p in Path(spool_dir).iterdir() if p.is_file())
    except OSError:
        return []
    if size:
        return [_check("dlq:spool", "warn",
                       f"{size} bytes spooled in {spool_dir} (rows the broker never got)")]
    return []


def check_disk(path, min_free_bytes):
    probe = Path(path)
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    try:
        usage = shutil.disk_usage(probe)
    except OSError:
        return []
    if usage.free < min_free_bytes:
        return [_check("disk:sink", "warn",
                       f"{usage.free // 2**20} MiB free on {probe}", free_bytes=usage.free)]
    return []


class State:
    """Small memory between health runs: DLQ depths and restart times."""

    def __init__(self, path=None):
        default = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
        self.path = Path(path or os.environ.get("RAT_HEALTH_STATE")
                         or default / "rat" / "health.json")
        try:
            self.data = json.loads(self.path.read_text())
        except (OSError, ValueError):
            self.data = {}
        if not isinstance(self.data, dict):
            self.data = {}

    def save(self):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(json.dumps(self.data))
            os.replace(tmp, self.path)
        except OSError:
            pass


def fix(checks, backend, state, now_s, cooldown_s=300, run=subprocess.run):
    """Restart each piece a failed check points at, at most once per
    cooldown so a piece that cannot start is not restarted in a tight loop.
    The broker goes first: the others depend on it."""
    table = pieces(backend)
    wanted = [c["piece"] for c in checks if c["status"] == "fail" and c.get("piece")]
    ordered = [name for name in table if name in wanted]
    restarts = state.data.setdefault("restarts", {})
    actions = []
    for name in ordered:
        last = restarts.get(name, 0)
        if now_s - last < cooldown_s:
            actions.append({"piece": name, "action": "skipped",
                            "detail": f"restarted {round(now_s - last)}s ago"})
            continue
        result = _systemctl("restart", table[name], run=run)
        restarts[name] = now_s
        actions.append({"piece": name,
                        "action": "restarted" if result.returncode == 0 else "restart-failed",
                        "detail": result.stderr.strip()})
    return actions


def overall(checks) -> str:
    statuses = {c["status"] for c in checks}
    return "fail" if "fail" in statuses else "warn" if "warn" in statuses else "ok"
