import argparse
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

from rat_producers import iggy, plugin_tools, supervise
from rat_producers.app import App
from rat_producers.cursor import Cursor
from rat_producers.extract import extract_entities
from rat_producers.loader import load_all
from rat_producers.producer import backend, connect, dlq, emit
from rat_producers.schema import check
from rat_producers.status import (
    age,
    broker_ok,
    cursor_rows,
    dlq_depths,
    dlq_topics,
    human,
    interval_seconds,
    isotime,
    peek,
    sink_sizes,
)

log = logging.getLogger("rat")


def entity_text(manifest, envelope) -> str:
    """Text for extraction: payload values named by [entities].from_fields,
    in field order, missing keys skipped."""
    fields = (manifest.get("entities") or {}).get("from_fields") or []
    payload = envelope.get("payload")
    if not isinstance(payload, dict):
        return ""
    return " ".join(str(payload[f]) for f in fields if f in payload)


def normalize_entities(entities) -> list[str]:
    """Drop blanks and duplicates, preserving order."""
    seen = set()
    out = []
    for entity in entities:
        if not isinstance(entity, str):
            continue
        entity = entity.strip()
        if not entity or entity in seen:
            continue
        seen.add(entity)
        out.append(entity)
    return out


def extract(manifest, envelope, extractor) -> list[str]:
    return normalize_entities(extractor(entity_text(manifest, envelope)))


def _event_time(env):
    ts = env.get("ts_ms") if isinstance(env, dict) else None
    return ts if isinstance(ts, int) and not isinstance(ts, bool) else 0


def run(app, cursor, producer, once=False, stop=None, reload=None, beat=None):
    """Poll every source in a loop. `reload()` (optional) is asked between
    cycles and during the wait; when it returns a new App the loop carries on
    with it, which is how an added or edited plugin is picked up live.
    `beat(source, error)` (optional) records that the loop is alive and how
    each source's poll went, for `rat health`."""
    beat = beat or (lambda source=None, error=None: None)
    while stop is None or not stop.is_set():
        if reload is not None:
            app = reload() or app
        beat()
        for name, poll in sorted(app.sources.items()):
            try:
                since = cursor.get(name)
                manifest = app.manifests.get(name, {})
                validator = app.schemas.get(name)
                extractor = app.extractors.get(name, extract_entities)
                # Oldest first, whatever order the adapter returned: the engine
                # drops events that arrive far behind newer ones, and the
                # cursor must not pass an event that has not been sent yet.
                for env in sorted(poll(since), key=_event_time):
                    env["entities"] = extract(manifest, env, extractor)
                    problems = check(env, validator)
                    if problems:
                        dlq(env, producer, "schema: " + "; ".join(problems))
                        continue
                    emit(env, producer)
                    cursor.put(name, env["ts_ms"])
                beat(name)
            except Exception as err:
                log.warning("source %s failed: %s", name, err)
                beat(name, err)
        if once:
            return
        if not app.manifests and reload is None:
            return
        wait = min((interval_seconds(m["interval"]) for m in app.manifests.values()),
                   default=RELOAD_CHECK_S)
        if reload is not None:
            # sleep in short slices so a plugin change is noticed promptly
            deadline = time.monotonic() + wait
            while (left := deadline - time.monotonic()) > 0:
                if stop is None:
                    time.sleep(min(left, RELOAD_CHECK_S))
                elif stop.wait(min(left, RELOAD_CHECK_S)):
                    return
                beat()
                fresh = reload()
                if fresh is not None:
                    app = fresh
                    break
        elif stop is None:
            time.sleep(wait)
        elif stop.wait(wait):
            return


RELOAD_CHECK_S = 2


def reloader(roots=None, provision=None):
    """A reload() for run(): returns a freshly loaded App when any plugin
    file changed since the last call, else None. `provision(app)` runs after
    each reload (topic creation for a new plugin)."""
    roots = default_plugin_roots() if roots is None else roots
    state = {"sig": plugin_tools.files_signature(roots)}

    def reload():
        sig = plugin_tools.files_signature(roots)
        if sig == state["sig"]:
            return None
        state["sig"] = sig
        app = load_app(roots)
        log.info("plugins reloaded: %s", " ".join(sorted(app.manifests)) or "none")
        for failure in app.load_errors:
            log.warning("plugin %s skipped: %s", failure["path"], failure["error"])
        if provision is not None:
            try:
                provision(app)
            except Exception as err:
                log.warning("topic provisioning after reload failed: %s", err)
        return app

    return reload


def _provision_after_reload(app):
    if backend() == "iggy":
        iggy.provision(_iggy_client(), iggy.plugin_topics(app.manifests.values()),
                       log=log.info)
    else:
        log.warning("RAT_BROKER=kafka: run ./scripts/make-topics.sh for new plugin topics")


def user_plugins_dir() -> Path:
    """Where a user adds their own sources: $RAT_HOME/plugins, by default
    ~/rat/plugins. `rat plugin new` writes here and a running `rat run`
    watches it."""
    home = os.environ.get("RAT_HOME")
    return (Path(home) if home else Path.home() / "rat") / "plugins"


def default_plugin_roots() -> list[Path]:
    """Plugin roots in load order; a later root overrides an earlier one."""
    roots: list[Path] = []
    if "RAT_PLUGINS_DIR" in os.environ:
        roots.append(Path(os.environ["RAT_PLUGINS_DIR"]))
    elif "RAT_ROOT" in os.environ:
        roots.append(Path(os.environ["RAT_ROOT"]) / "plugins")

    in_tree = Path(__file__).resolve().parents[2] / "plugins"
    if in_tree.is_dir() and in_tree not in roots:
        roots.append(in_tree)

    cwd_plugins = Path("plugins").resolve()
    if cwd_plugins.is_dir() and cwd_plugins not in [r.resolve() for r in roots if r.exists()]:
        roots.append(Path("plugins"))

    roots.extend([
        Path("/var/lib/rat/plugins"),
        Path.home() / ".config" / "rat" / "plugins",
    ])
    # The user's own directory wins. When the checkout itself is ~/rat this is
    # the in-tree directory already listed above.
    user = user_plugins_dir()
    if user.resolve() not in [r.resolve() for r in roots]:
        roots.append(user)
    return roots


def load_app(roots=None):
    """Every plugin that loads. Failures are kept in app.load_errors instead
    of raising, so one broken plugin never stops the others or the CLI."""
    app = App()
    load_all(app, default_plugin_roots() if roots is None else roots, strict=False)
    return app


def scaffold_root() -> Path:
    """Where `rat plugin new` writes: $RAT_PLUGINS_DIR when set, else the
    user's plugin directory (~/rat/plugins)."""
    if "RAT_PLUGINS_DIR" in os.environ:
        return Path(os.environ["RAT_PLUGINS_DIR"])
    return user_plugins_dir()


def find_plugin(target, roots=None) -> Path:
    """A plugin directory from a path or a plugin name (later root wins)."""
    path = Path(target)
    if (path / "plugin.toml").is_file():
        return path
    found = None
    for root in default_plugin_roots() if roots is None else roots:
        if (Path(root) / target / "plugin.toml").is_file():
            found = Path(root) / target
    return found if found is not None else path


def plugins_data(app) -> dict:
    return {
        "plugins": [{"name": name, "topic": m["topic"], "interval": m["interval"],
                     "path": str(app.plugin_dirs.get(name, "")),
                     "has_adapter": name in app.sources}
                    for name, m in sorted(app.manifests.items())],
        "errors": app.load_errors,
        "roots": [str(r) for r in default_plugin_roots()],
    }


def print_plugins(app, as_json=False) -> int:
    if as_json:
        print(json.dumps(plugins_data(app), indent=2))
    else:
        for name, m in sorted(app.manifests.items()):
            print(f"{name}  {m['topic']}  {m['interval']}")
        for failure in app.load_errors:
            print(f"FAILED  {failure['path']}  {failure['error']}")
    return 1 if app.load_errors else 0


def plugin_new(args) -> int:
    try:
        path = plugin_tools.scaffold(Path(args.dir) if args.dir else scaffold_root(),
                                     args.name, interval=args.interval)
    except (ValueError, OSError) as err:
        print(f"error: {err}")
        return 1
    print(f"created {path}")
    print(f"next:   edit {path / 'adapter.py'}, then: rat plugin check {args.name}")
    return 0


def plugin_check(args) -> int:
    path = find_plugin(args.target)
    since = None
    if args.since_cursor:
        db = os.environ.get("RAT_CURSOR_DB", "rat-cursors.db")
        if Path(db).is_file():
            since = Cursor(Path(db)).get(path.name)
    report = plugin_tools.check(path, since_ms=since, sample=args.sample,
                                entities_of=extract)
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0 if report["ok"] else 1
    print(f"plugin   {report['name'] or path.name}   {report['path']}")
    for err in report["errors"]:
        print(f"error    {err}")
    if not report["errors"]:
        print(f"poll     {report['envelopes']} envelopes in {report['poll_seconds']}s   "
              f"valid={report['valid']}  invalid={report['invalid_total']}  "
              f"with_entities={report['with_entities']}")
    for bad in report["invalid"]:
        print(f"invalid  {bad['event_id']}: {'; '.join(bad['problems'])}")
    for warning in report["warnings"]:
        print(f"warning  {warning}")
    for env in report["sample"]:
        print("sample   " + json.dumps(env, sort_keys=True))
    print("result   " + ("ok (nothing was sent, cursor untouched)" if report["ok"]
                         else "FAILED"))
    return 0 if report["ok"] else 1


def _consumer(bootstrap):
    from kafka import KafkaConsumer
    return KafkaConsumer(bootstrap_servers=bootstrap, request_timeout_ms=4000)


def _bootstrap():
    return os.environ.get("RAT_BOOTSTRAP", "localhost:9092")


def _iggy_client():
    return iggy.IggyClient.from_env()


def _broker_label():
    if backend() == "iggy":
        cfg = iggy.config_from_env()
        return f"iggy {cfg['url']} stream={cfg['stream']}"
    return _bootstrap()


def _depths(app):
    """DLQ depth per topic from the selected backend."""
    if backend() == "iggy":
        return iggy.dlq_depths(_iggy_client(), dlq_topics(app))
    consumer = _consumer(_bootstrap())
    try:
        return dlq_depths(consumer, dlq_topics(app))
    finally:
        consumer.close()


def _broker_up():
    if backend() == "iggy":
        return _iggy_client().ping()
    return broker_ok(_bootstrap())


def status_data(app) -> dict:
    label = _broker_label()
    up = _broker_up()
    db = os.environ.get("RAT_CURSOR_DB", "rat-cursors.db")
    now_ms = time.time() * 1000
    sources = [{"name": name, "cursor_ms": last,
                "age_ms": int(now_ms - last) if last else None,
                "interval": app.manifests[name]["interval"], "state": state}
               for name, last, _interval, state in cursor_rows(app, Cursor(Path(db)))]
    dlq_depth, dlq_error = None, None
    if up:
        try:
            dlq_depth = _depths(app)
        except Exception as err:
            # broker dropped between the probe and the depth fetch
            dlq_error = str(err)
    sink_dir = os.environ.get("RAT_SINK_DIR", "/tmp/rat")
    return {"broker": {"label": label, "up": up}, "sources": sources,
            "dlq": dlq_depth, "dlq_error": dlq_error,
            "sinks": sink_sizes(sink_dir), "sink_dir": sink_dir,
            "plugin_errors": app.load_errors}


def print_status(app, as_json=False):
    data = status_data(app)
    if as_json:
        print(json.dumps(data, indent=2))
        return
    print(f"broker   {data['broker']['label']}   {'up' if data['broker']['up'] else 'DOWN'}")
    print("source   cursor                   age    interval  state")
    for row in data["sources"]:
        last = row["cursor_ms"]
        ts = isotime(last) if last else "-"
        age_s = age(row["age_ms"]) if last else "-"
        print(f"{row['name']:<8} {ts:<24} {age_s:<6} {row['interval']:<9} {row['state']}")
    if data["dlq"] is not None:
        print("dlq      " + "  ".join(f"{t}={d}" for t, d in data["dlq"].items()))
    elif data["dlq_error"] is not None:
        print(f"dlq      (broker error: {data['dlq_error']})")
    else:
        print("dlq      (broker down)")
    print("sinks    " + "  ".join(f"{k}={human(v)}" for k, v in data["sinks"].items()))
    for failure in data["plugin_errors"]:
        print(f"plugin   FAILED {failure['path']}: {failure['error']}")


def dlq_data(app, args) -> dict:
    """{"broker", "up", "error", "depths", "rows"} for either backend."""
    label = _broker_label()
    out = {"broker": label, "up": False, "error": None, "depths": {}, "rows": []}
    topics = [args.topic] if args.topic else dlq_topics(app)
    if backend() == "iggy":
        client = _iggy_client()
        if not client.ping():
            return out
        out["up"] = True
        try:
            out["depths"] = iggy.dlq_depths(client, topics)
            out["rows"] = [r for t in topics for r in iggy.peek(client, t, n=args.n)]
        except Exception as err:
            out["error"] = f"error fetching DLQ state ({err})"
        return out
    bootstrap = _bootstrap()
    # consumer construction is lazy: probe first, then guard every fetch
    if not broker_ok(bootstrap):
        return out
    try:
        consumer = _consumer(bootstrap)
    except Exception as err:
        out["error"] = f"DOWN ({err})"
        return out
    out["up"] = True
    try:
        out["depths"] = dlq_depths(consumer, topics)
        out["rows"] = [row for t in topics for row in peek(consumer, t, n=args.n)]
    except Exception as err:
        out["error"] = f"error fetching DLQ state ({err})"
    finally:
        consumer.close()
    return out


def print_dlq(app, args):
    data = dlq_data(app, args)
    if getattr(args, "json", False):
        print(json.dumps(data, indent=2, default=str))
        return
    if data["error"]:
        print(f"broker {data['broker']}: {data['error']}")
        return
    if not data["up"]:
        print(f"broker {data['broker']}: DOWN")
        return
    for t, d in data["depths"].items():
        print(f"{t}  {d} messages")
    for row in data["rows"]:
        print(f"{row['topic']}  offset={row['offset']}  "
              f"error={row['error'] or '-'}")
        print("  " + json.dumps(row["value"], sort_keys=True))


def provision_topics(app, wait_s=0):
    """Create the Iggy stream + every plugin topic and its DLQ. Kafka keeps
    scripts/make-topics.sh."""
    if backend() != "iggy":
        print("RAT_BROKER=kafka: use ./scripts/make-topics.sh (needs the kafka container)")
        return 1
    client = _iggy_client()
    if wait_s and not iggy.wait_ready(client, timeout_s=wait_s):
        print(f"broker {_broker_label()}: not ready after {wait_s}s")
        return 1
    topics = iggy.plugin_topics(app.manifests.values())
    if not topics:
        print("no plugin topics found")
        return 1
    iggy.provision(client, topics)
    print("topics   " + " ".join(client.topics()))
    return 0


BROKER_RETRY_S = 3


def health_data(app, fix=False, run=None) -> dict:
    """Every check `rat health` makes, and with fix=True the restarts taken."""
    run = run or subprocess.run
    be = backend()
    now = time.time()
    now_ms = now * 1000
    state = supervise.State()
    checks = supervise.check_units(be, run=run)

    up = _broker_up()
    if not up:
        # Restarting the broker costs events (producers spool while it is
        # away), so one lost ping is not enough.
        time.sleep(BROKER_RETRY_S)
        up = _broker_up()
    checks.append(supervise._check(
        "broker:reachable", "ok" if up else "fail",
        f"{_broker_label()} {'up' if up else 'DOWN'}", piece=None if up else "broker"))

    sink_dir = os.environ.get("RAT_SINK_DIR", "/tmp/rat")
    if be == "iggy" and up:
        checkpoint_dir = os.environ.get("RAT_CHECKPOINT_DIR",
                                        os.path.join(sink_dir, "checkpoints"))
        try:
            checks.append(supervise.check_engine(
                _iggy_client(), checkpoint_dir, now_ms,
                float(os.environ.get("RAT_HEALTH_ENGINE_STALL_S", "120")),
                state.data.setdefault("engine_wait", {})))
        except Exception as err:
            checks.append(supervise._check("engine:progress", "warn", f"could not check: {err}"))

    checks.extend(supervise.check_producers(
        supervise.read_heartbeat(),
        [interval_seconds(m["interval"]) for m in app.manifests.values()],
        now_ms, float(os.environ.get("RAT_HEALTH_PRODUCER_STALL_S", "600"))))

    if up:
        try:
            depths = _depths(app)
            checks.extend(supervise.check_dlq(depths, state.data.get("dlq")))
            state.data["dlq"] = depths
        except Exception as err:
            checks.append(supervise._check("dlq:depth", "warn", f"could not check: {err}"))
    from rat_producers.producer import _spool_dir
    checks.extend(supervise.check_spool(_spool_dir()))
    if "://" not in sink_dir:
        checks.extend(supervise.check_disk(
            sink_dir, int(os.environ.get("RAT_HEALTH_MIN_FREE_MB", "1024")) * 2**20))
    for failure in app.load_errors:
        checks.append(supervise._check(
            f"plugin:{Path(failure['path']).name}", "warn", f"not loaded: {failure['error']}"))

    supervise.respect_holds(checks)
    actions = supervise.fix(checks, be, state, now, run=run) if fix else []
    state.save()
    return {"status": supervise.overall(checks), "backend": be, "checks": checks,
            "actions": actions}


def print_health(app, as_json=False, fix=False) -> int:
    data = health_data(app, fix=fix)
    if as_json:
        print(json.dumps(data, indent=2))
    else:
        for c in data["checks"]:
            print(f"{c['status']:<5} {c['name']:<22} {c['detail']}")
        for a in data["actions"]:
            print(f"fix   {a['piece']:<22} {a['action']} {a['detail']}".rstrip())
        print(f"health {data['status']}")
    return 1 if data["status"] == "fail" else 0


def engine_passthrough(args) -> int:
    """Hand a command to the rat-rs binary so there is one CLI to learn."""
    binary = supervise.engine_binary()
    if binary is None:
        print("rat-rs not found: cargo build --release -p rat-rs (or set RAT_ENGINE_BIN)")
        return 127
    try:
        return subprocess.call([binary, *args])
    except OSError as err:
        print(f"cannot run {binary}: {err}")
        return 127


def show_logs(args) -> int:
    try:
        cmd = supervise.logs_command(backend(), args.piece, lines=args.n, follow=args.follow)
    except ValueError as err:
        print(err)
        return 2
    try:
        return subprocess.call(cmd)
    except KeyboardInterrupt:
        return 0


def main(argv=None):
    # same broker and paths as the services, unless the shell says otherwise
    supervise.load_env_file()
    argv = sys.argv[1:] if argv is None else list(argv)
    if argv and argv[0] in ("sql", "query", "engine"):
        # handed over untouched: these flags belong to rat-rs, not to argparse
        return engine_passthrough(argv[1:] if argv[0] == "engine" else argv)
    parser = argparse.ArgumentParser(prog="rat")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name, text in (("up", "start"), ("down", "stop"), ("restart", "restart")):
        control_parser = sub.add_parser(
            name, help=f"{text} the stack, or one piece (broker, producers, engine)")
        control_parser.add_argument("piece", nargs="?", default=None)
    logs_parser = sub.add_parser("logs", help="service logs for the stack or one piece")
    logs_parser.add_argument("piece", nargs="?", default=None)
    logs_parser.add_argument("-n", type=int, default=50)
    logs_parser.add_argument("-f", "--follow", action="store_true")
    health_parser = sub.add_parser(
        "health", help="is every piece running and doing its job (exit 1 if not)")
    health_parser.add_argument("--json", action="store_true")
    health_parser.add_argument("--fix", action="store_true",
                               help="restart pieces that are down or stuck")
    for name, text in (("sql", "run SQL over the Parquet tables (rat-rs sql)"),
                       ("query", "latest raw and correlated rows (rat-rs query)"),
                       ("engine", "any rat-rs command, e.g. rat engine digest")):
        passthrough = sub.add_parser(name, help=text, add_help=False)
        passthrough.add_argument("args", nargs=argparse.REMAINDER)
    plugins_parser = sub.add_parser("plugins", help="loaded plugins and any that failed")
    plugins_parser.add_argument("--json", action="store_true")
    plugin_parser = sub.add_parser("plugin", help="author a plugin: new, check")
    plugin_sub = plugin_parser.add_subparsers(dest="plugin_cmd", required=True)
    new_parser = plugin_sub.add_parser("new", help="scaffold plugin.toml, schema.json, adapter.py")
    new_parser.add_argument("name")
    new_parser.add_argument("--dir", default=None,
                            help="plugins root to create it in (default: ~/rat/plugins)")
    new_parser.add_argument("--interval", default="5m")
    check_parser = plugin_sub.add_parser(
        "check", help="load and poll once as a dry run: nothing sent, cursor untouched")
    check_parser.add_argument("target", help="plugin name or directory")
    check_parser.add_argument("--json", action="store_true")
    check_parser.add_argument("--sample", type=int, default=3,
                              help="envelopes to print (default 3)")
    check_parser.add_argument("--since-cursor", action="store_true",
                              help="poll from the stored cursor instead of from scratch")
    run_parser = sub.add_parser("run")
    run_parser.add_argument("--once", action="store_true")
    run_parser.add_argument("--no-reload", action="store_true",
                            help="do not pick up plugin changes while running")
    status_parser = sub.add_parser("status")
    status_parser.add_argument("--json", action="store_true")
    topics_parser = sub.add_parser("topics", help="create iggy stream/topics (RAT_BROKER=iggy)")
    topics_parser.add_argument("--wait", type=int, default=0,
                               help="seconds to wait for the broker /ping first")
    dlq_parser = sub.add_parser("dlq")
    dlq_parser.add_argument("--topic", default=None,
                            help="one DLQ topic (default: every source's)")
    dlq_parser.add_argument("--n", type=int, default=5,
                            help="recent messages to print (default 5)")
    dlq_parser.add_argument("--json", action="store_true")
    dash_parser = sub.add_parser("dash", help="live web view of broker, engine and parquet")
    dash_parser.add_argument("--host", default="127.0.0.1")
    dash_parser.add_argument("--port", type=int, default=8765)
    dash_parser.add_argument("--cap", type=int, default=5000,
                             help="envelopes kept in memory (default 5000)")
    args = parser.parse_args(argv)

    if args.cmd in ("up", "down", "restart"):
        return supervise.control(args.cmd, backend(), args.piece)
    if args.cmd == "logs":
        return show_logs(args)
    if args.cmd == "plugin":
        # authoring commands work on one plugin and must not depend on the rest
        return plugin_new(args) if args.plugin_cmd == "new" else plugin_check(args)
    app = load_app()
    if args.cmd == "plugins":
        return print_plugins(app, as_json=args.json)
    elif args.cmd == "run":
        logging.basicConfig(
            level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
        logging.getLogger("kafka").setLevel(logging.WARNING)
        db = os.environ.get("RAT_CURSOR_DB", "rat-cursors.db")
        stop = threading.Event()
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        signal.signal(signal.SIGINT, lambda *_: stop.set())
        for failure in app.load_errors:
            log.warning("plugin %s skipped: %s", failure["path"], failure["error"])
        producer = connect(_bootstrap())
        reload = (None if args.once or args.no_reload
                  else reloader(provision=_provision_after_reload))
        try:
            run(app, Cursor(Path(db)), producer, once=args.once, stop=stop, reload=reload,
                beat=None if args.once else supervise.Heartbeat())
        finally:
            producer.flush(timeout=10)
            producer.close(timeout=10)
    elif args.cmd == "status":
        print_status(app, as_json=args.json)
    elif args.cmd == "health":
        try:
            return print_health(app, as_json=args.json, fix=args.fix)
        except Exception:
            # 1 means "a check failed", which rat-health.service accepts. A
            # watchdog that cannot check anything must show up as failed.
            traceback.print_exc()
            return 3
    elif args.cmd == "topics":
        return provision_topics(app, wait_s=args.wait)
    elif args.cmd == "dlq":
        print_dlq(app, args)
    elif args.cmd == "dash":
        from rat_producers.dash import serve
        logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
        logging.getLogger("kafka").setLevel(logging.ERROR)
        sink_dir = os.environ.get("RAT_SINK_DIR", "/tmp/rat")
        serve(app, host=args.host, port=args.port, cap=args.cap, bootstrap=_broker_label(),
              sink_dir=sink_dir,
              checkpoint_dir=os.environ.get("RAT_CHECKPOINT_DIR",
                                            os.path.join(sink_dir, "checkpoints")),
              cursor_db=os.environ.get("RAT_CURSOR_DB", "rat-cursors.db"))
