import json
import os
import subprocess
import time

from rat_producers import cli, supervise
from rat_producers.app import App
from rat_producers.cli import main, run
from rat_producers.cursor import Cursor


class FakeSystemd:
    """Stands in for `systemctl --user`: unit -> ActiveState, records calls."""

    def __init__(self, states, fail=()):
        self.states, self.fail, self.calls = dict(states), set(fail), []

    def __call__(self, cmd, **_):
        assert cmd[:2] == ["systemctl", "--user"]
        verb, unit = cmd[2], cmd[3]
        if verb == "show":
            state = self.states.get(unit)
            out = ("LoadState=not-found\nActiveState=inactive\n" if state is None
                   else f"LoadState=loaded\nActiveState={state}\n")
            return subprocess.CompletedProcess(cmd, 0, out, "")
        self.calls.append((verb, unit))
        if unit in self.fail:
            return subprocess.CompletedProcess(cmd, 1, "", "boom")
        self.states[unit] = "inactive" if verb == "stop" else "active"
        return subprocess.CompletedProcess(cmd, 0, "", "")


ALL_UP = {"rat-iggy.service": "active", "rat-producers.service": "active",
          "rat-engine.service": "active", "rat-health.timer": "active"}


def test_up_and_down_order_the_pieces_and_the_watchdog():
    systemd, lines = FakeSystemd({u: "inactive" for u in ALL_UP}), []
    assert supervise.control("up", "iggy", run=systemd, out=lines.append) == 0
    assert systemd.calls == [("start", "rat-iggy.service"), ("start", "rat-producers.service"),
                             ("start", "rat-engine.service"), ("start", "rat-health.timer")]
    systemd.calls.clear()
    assert supervise.control("down", "iggy", run=systemd, out=lines.append) == 0
    # consumers first, broker last, and the watchdog must not undo the stop
    assert systemd.calls == [("stop", "rat-engine.service"), ("stop", "rat-producers.service"),
                             ("stop", "rat-iggy.service"), ("stop", "rat-health.timer")]


def test_one_piece_unknown_piece_and_missing_units():
    systemd, lines = FakeSystemd(ALL_UP), []
    assert supervise.control("restart", "iggy", "engine", run=systemd, out=lines.append) == 0
    assert systemd.calls == [("restart", "rat-engine.service")]
    assert supervise.control("up", "iggy", "nope", run=systemd, out=lines.append) == 2
    lines.clear()
    assert supervise.control("up", "iggy", run=FakeSystemd({}), out=lines.append) == 1
    assert "install.sh --broker iggy" in lines[-1]
    assert supervise.control("up", "kafka", "engine",
                             run=FakeSystemd({"rat-spark.service": "inactive"}),
                             out=lines.append) == 0


def test_env_file_fills_only_unset_keys(tmp_path):
    env_file = tmp_path / "env"
    env_file.write_text('# comment\nRAT_BROKER=iggy\nRAT_SINK_DIR="/data/sink"\n\nbroken line\n')
    environ = {"RAT_BROKER": "kafka"}
    assert supervise.load_env_file(env_file, environ) == ["RAT_SINK_DIR"]
    assert environ == {"RAT_BROKER": "kafka", "RAT_SINK_DIR": "/data/sink"}
    assert supervise.load_env_file(tmp_path / "missing", environ) == []


def test_run_writes_a_heartbeat_with_each_sources_result(tmp_path):
    def bad(since):
        raise RuntimeError("api down")

    app = App()
    app.add_source("good", poll=lambda since: [])
    app.add_source("bad", poll=bad)
    for name in ("good", "bad"):
        app.manifests[name] = {"interval": "60s"}
        app.schemas[name] = None
    beat = supervise.Heartbeat(tmp_path / "hb.json")
    run(app, Cursor(tmp_path / "c.db"), producer=None, once=True, beat=beat)
    run(app, Cursor(tmp_path / "c.db"), producer=None, once=True, beat=beat)
    data = supervise.read_heartbeat(tmp_path / "hb.json")
    assert abs(data["ts_ms"] / 1000 - time.time()) < 5
    assert data["sources"]["good"]["error"] is None and data["sources"]["good"]["ok_ms"]
    assert data["sources"]["bad"]["failures"] == 2
    assert "api down" in data["sources"]["bad"]["error"]


def test_run_sends_each_poll_oldest_first(tmp_path):
    sent = []

    class Recorder:
        def send(self, topic, key, value, headers=None):
            sent.append(json.loads(value)["event_id"])
            return self

        def get(self, timeout=None):
            return None

    def env(event_id, ts):
        return {"event_id": event_id, "source": "hn", "entities": [], "ts_ms": ts,
                "payload": {"title": "t"}}

    app = App()
    app.add_source("hn", poll=lambda since: [env("c", 30), env("a", 10), env("b", 20)])
    app.manifests["hn"] = {"interval": "60s", "topic": "events.hn"}
    app.schemas["hn"] = None
    cursor = Cursor(tmp_path / "c.db")
    run(app, cursor, Recorder(), once=True)
    assert sent == ["a", "b", "c"] and cursor.get("hn") == 30


def test_producer_checks_tell_a_stuck_loop_from_a_failing_source():
    now = 1_000_000_000
    fresh = {"ts_ms": now - 5_000, "sources": {
        "hn": {"error": None}, "rss": {"error": "HTTP 500", "failures": 4}}}
    loop, source = supervise.check_producers(fresh, [60], now, 600)
    assert (loop["status"], loop["piece"]) == ("ok", None)
    assert (source["name"], source["status"], source["piece"]) == ("source:rss", "warn", None)

    stuck = {"ts_ms": now - 700_000, "sources": {}}
    [loop] = supervise.check_producers(stuck, [60], now, 600)
    assert (loop["status"], loop["piece"]) == ("fail", "producers")
    # an hourly plugin set is not stuck after 700 s
    [loop] = supervise.check_producers(stuck, [3600], now, 600)
    assert loop["status"] == "ok"
    [none] = supervise.check_producers(None, [60], now, 600)
    assert none["status"] == "warn"


class FakeBroker:
    def __init__(self, ends):
        self.ends = ends  # topic -> {partition: end offset (exclusive)}

    def topics(self):
        return sorted(self.ends)

    def get_topic(self, topic):
        return {"partitions": [{"id": p, "messages_count": end, "current_offset": end - 1}
                               for p, end in self.ends[topic].items()]}


def _checkpoint(tmp_path, offsets, age_s):
    d = tmp_path / "checkpoints" / "rat-rs"
    d.mkdir(parents=True, exist_ok=True)
    path = d / "checkpoint.json"
    path.write_text(json.dumps({
        "batch_id": 9, "position": {"iggy": {"offsets": offsets}}, "rejects": {"malformed": 2},
        "engine": {"counters": {"late_dropped": 5}}}))
    stamp = time.time() - age_s
    os.utime(path, (stamp, stamp))
    return tmp_path / "checkpoints"


def test_engine_is_stuck_only_when_input_waits_and_commits_stopped(tmp_path):
    broker = FakeBroker({"events.hn": {0: 10, 1: 4}, "events.hn.dlq": {0: 99}, "other": {0: 7}})
    now_ms = time.time() * 1000
    caught_up = {"events.hn": {"0": 10, "1": 4}}
    behind = {"events.hn": {"0": 10, "1": 1}}
    memory = {}

    def at(minutes, offsets, age_s=3600):
        return supervise.check_engine(broker, _checkpoint(tmp_path, offsets, age_s),
                                      now_ms + minutes * 60_000, 120, memory)

    idle = at(0, caught_up)
    assert (idle["status"], idle["lag"]) == ("ok", 0), "an idle engine has an old checkpoint"
    # the first message after a quiet hour is unread for a moment: not a stall
    assert (at(1, behind)["status"], at(2, behind)["status"]) == ("ok", "ok")
    assert at(3, caught_up)["status"] == "ok" and memory == {}
    # the same input still waiting minutes later is
    assert [at(m, behind)["status"] for m in (4, 5, 6)] == ["ok"] * 3
    stuck = at(7, behind)
    assert (stuck["status"], stuck["piece"], stuck["lag"]) == ("fail", "engine", 3)
    assert "no commit for 180s" in stuck["detail"]
    assert (stuck["late_dropped"], stuck["rejected"], stuck["batch"]) == (5, 2, 9)
    # a wait nobody watched (watchdog off for an hour) starts over
    assert at(67, behind)["status"] == "ok"
    # a topic the engine has never read counts in full; DLQ and foreign topics never
    assert at(68, {})["lag"] == 14
    missing = supervise.check_engine(broker, tmp_path / "nowhere", now_ms, 120, {})
    assert missing["status"] == "warn"


def test_an_engine_that_commits_while_behind_is_not_stuck(tmp_path):
    broker = FakeBroker({"events.hn": {0: 1000}})
    memory = {}
    for minute in range(10):
        checkpoints = _checkpoint(tmp_path, {"events.hn": {"0": minute}}, 5)
        path = checkpoints / "rat-rs" / "checkpoint.json"
        path.write_text(json.dumps({**json.loads(path.read_text()), "batch_id": minute}))
        check = supervise.check_engine(broker, checkpoints, minute * 60_000, 120, memory)
        assert check["status"] == "ok" and check["lag"] == 1000 - minute


def test_a_checkpoint_past_the_brokers_end_is_reported_not_restarted(tmp_path):
    broker = FakeBroker({"events.hn": {0: 5, 1: 0}})
    check = supervise.check_engine(
        broker, _checkpoint(tmp_path, {"events.hn": {"0": 90, "1": 70}}, 5), 0, 120, {})
    # partition 1 is merely empty, as after retention
    assert (check["status"], check["piece"]) == ("fail", None)
    assert "past the end of events.hn/0:" in check["detail"]


def test_lag_counts_only_topics_the_engine_is_configured_to_read(monkeypatch):
    broker = FakeBroker({"events.hn": {0: 3}, "events.rss": {0: 5}, "events.hn.dlq": {0: 9}})
    assert supervise.engine_lag(broker, {}) == (8, [])
    monkeypatch.setenv("RAT_IGGY_TOPIC_PATTERN", r"events\.hn")
    assert supervise.engine_lag(broker, {}) == (3, [])
    monkeypatch.setenv("RAT_IGGY_TOPIC_PATTERN", r"events\..*")
    monkeypatch.setenv("RAT_IGGY_TOPIC_EXCLUDE", "")
    assert supervise.engine_lag(broker, {}) == (17, [])


def test_a_crash_looping_unit_fails_without_another_restart():
    def systemd(cmd, **_):
        return subprocess.CompletedProcess(
            cmd, 0, "LoadState=loaded\nActiveState=activating\nSubState=auto-restart\n", "")

    checks = supervise.check_units("iggy", run=systemd)
    assert {(c["status"], c["piece"]) for c in checks} == {("fail", None)}


def test_a_piece_taken_down_stays_down_until_it_is_started_again():
    systemd = FakeSystemd(ALL_UP)

    def failing():
        checks = [*supervise.check_units("iggy", run=systemd),
                  supervise._check("engine:progress", "fail", "9 unread", piece="engine")]
        return [c["name"] for c in supervise.respect_holds(checks) if c["status"] == "fail"]

    supervise.control("down", "iggy", "engine", run=systemd, out=lambda _: None)
    assert supervise.held() == {"engine"} and failing() == []
    systemd.states["rat-producers.service"] = "failed"
    assert failing() == ["service:producers"], "only the held piece is exempt"
    systemd.states["rat-producers.service"] = "active"
    supervise.control("up", "iggy", "engine", run=systemd, out=lambda _: None)
    assert supervise.held() == set() and failing() == ["engine:progress"]
    # started behind our back: the hold ends as well
    supervise.control("down", "iggy", "engine", run=systemd, out=lambda _: None)
    systemd.states["rat-engine.service"] = "active"
    assert failing() == ["engine:progress"] and supervise.held() == set()


def test_fix_restarts_broker_first_and_respects_the_cooldown(tmp_path):
    checks = [
        supervise._check("engine:progress", "fail", "stuck", piece="engine"),
        supervise._check("service:engine", "fail", "failed", piece="engine"),
        supervise._check("broker:reachable", "fail", "down", piece="broker"),
        supervise._check("source:rss", "warn", "failing"),
    ]
    systemd = FakeSystemd(ALL_UP, fail={"rat-engine.service"})
    state = supervise.State(tmp_path / "state.json")
    actions = supervise.fix(checks, "iggy", state, now_s=1000, run=systemd)
    assert systemd.calls == [("restart", "rat-iggy.service"), ("restart", "rat-engine.service")]
    assert [(a["piece"], a["action"]) for a in actions] == [
        ("broker", "restarted"), ("engine", "restart-failed")]
    state.save()

    systemd.calls.clear()
    state = supervise.State(tmp_path / "state.json")
    again = supervise.fix(checks, "iggy", state, now_s=1100, run=systemd)
    assert systemd.calls == [] and {a["action"] for a in again} == {"skipped"}
    supervise.fix(checks, "iggy", state, now_s=1400, run=systemd)
    assert len(systemd.calls) == 2


def test_dlq_growth_spool_and_disk_warnings(tmp_path):
    assert supervise.check_dlq({"events.hn.dlq": 3}, None) == []
    assert supervise.check_dlq({"events.hn.dlq": 3}, {"events.hn.dlq": 3}) == []
    [grew] = supervise.check_dlq({"events.hn.dlq": 5}, {"events.hn.dlq": 3})
    assert grew["status"] == "warn" and "3 -> 5" in grew["detail"]
    assert supervise.check_spool(tmp_path / "none") == []
    (tmp_path / "spool").mkdir()
    (tmp_path / "spool" / "x.jsonl").write_text("{}\n")
    assert supervise.check_spool(tmp_path / "spool")[0]["status"] == "warn"
    assert supervise.check_disk(tmp_path / "not" / "yet", 0) == []
    assert supervise.check_disk(tmp_path, 2**62)[0]["name"] == "disk:sink"


def test_health_command_reports_fixes_and_sets_the_exit_code(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("RAT_BROKER", "iggy")
    monkeypatch.setenv("RAT_SINK_DIR", str(tmp_path / "sink"))
    monkeypatch.setenv("RAT_DLQ_SPOOL", str(tmp_path / "spool"))
    monkeypatch.setattr(cli, "default_plugin_roots", lambda: [tmp_path / "plugins"])
    monkeypatch.setattr(cli, "_broker_up", lambda: False)
    systemd = FakeSystemd({**ALL_UP, "rat-engine.service": "failed"})
    monkeypatch.setattr(subprocess, "run", systemd)

    assert main(["health", "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "fail" and report["actions"] == []
    failed = {c["name"]: c["piece"] for c in report["checks"] if c["status"] == "fail"}
    assert failed == {"service:engine": "engine", "broker:reachable": "broker"}
    assert systemd.calls == [], "without --fix nothing is restarted"

    assert main(["health", "--fix"]) == 1
    out = capsys.readouterr().out
    assert systemd.calls == [("restart", "rat-iggy.service"), ("restart", "rat-engine.service")]
    assert "fix   broker" in out and "health fail" in out

    monkeypatch.setattr(cli, "_broker_up", lambda: True)
    monkeypatch.setattr(cli, "_depths", lambda app: {})
    monkeypatch.setattr(cli, "_iggy_client", lambda: FakeBroker({}))
    assert main(["health"]) == 0  # warnings (no heartbeat, no checkpoint) do not fail it
    assert "health warn" in capsys.readouterr().out

    # one lost ping is not an outage
    pings = iter([False, True])
    monkeypatch.setattr(cli, "_broker_up", lambda: next(pings))
    assert main(["health", "--fix"]) == 0
    assert systemd.calls == [("restart", "rat-iggy.service"), ("restart", "rat-engine.service")]

    # a check that crashes is not the same as a check that failed
    monkeypatch.setattr(cli, "_broker_up", lambda: 1 / 0)
    assert main(["health"]) == 3
    assert "ZeroDivisionError" in capsys.readouterr().err


def test_engine_commands_are_passed_through(tmp_path, monkeypatch, capsys):
    fake = tmp_path / "rat-rs"
    fake.write_text('#!/bin/sh\nprintf "%s|" "$@" > "$OUT"\nexit 3\n')
    fake.chmod(0o755)
    monkeypatch.setenv("RAT_ENGINE_BIN", str(fake))
    monkeypatch.setenv("OUT", str(tmp_path / "argv"))
    assert main(["sql", "SELECT 1", "--format", "jsonl"]) == 3
    assert (tmp_path / "argv").read_text() == "sql|SELECT 1|--format|jsonl|"
    assert main(["sql", "--format", "jsonl", "SELECT 1"]) == 3
    assert (tmp_path / "argv").read_text() == "sql|--format|jsonl|SELECT 1|"
    assert main(["engine", "digest", "--rows"]) == 3
    assert (tmp_path / "argv").read_text() == "digest|--rows|"
    monkeypatch.setenv("RAT_ENGINE_BIN", str(tmp_path / "missing"))
    assert main(["query"]) == 127


def test_logs_command_selects_units():
    assert supervise.logs_command("iggy", "engine", lines=5, follow=True) == [
        "journalctl", "--user", "--no-pager", "-n", "5", "-u", "rat-engine.service", "-f"]
    assert supervise.logs_command("iggy").count("-u") == 3
