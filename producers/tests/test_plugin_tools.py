import json
import threading

from rat_producers import cli, plugin_tools
from rat_producers.cli import extract, load_app, main, reloader, run
from rat_producers.cursor import Cursor


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value, headers=None):
        self.sent.append((topic, key, value, headers))
        return self

    def get(self, timeout=None):
        return None


def test_scaffold_is_a_plugin_that_passes_check(tmp_path):
    path = plugin_tools.scaffold(tmp_path, "crypto", interval="30s")
    assert sorted(p.name for p in path.iterdir()) == ["adapter.py", "plugin.toml", "schema.json"]
    report = plugin_tools.check(path, entities_of=extract)
    assert report["ok"] and report["errors"] == [] and report["warnings"] == []
    assert (report["name"], report["topic"], report["interval"]) == (
        "crypto", "events.crypto", "30s")
    assert report["envelopes"] == report["valid"] == report["with_entities"] == 1
    assert report["sample"][0]["entities"] == ["AAPL"]
    json.dumps(report)  # the report is what --json prints


def test_scaffold_refuses_bad_names_and_existing_dirs(tmp_path):
    for bad in ("Crypto", "../x", "a b", ""):
        try:
            plugin_tools.scaffold(tmp_path, bad)
        except ValueError:
            continue
        raise AssertionError(f"{bad!r} accepted")
    plugin_tools.scaffold(tmp_path, "crypto")
    try:
        plugin_tools.scaffold(tmp_path, "crypto")
    except FileExistsError:
        return
    raise AssertionError("overwrote an existing plugin")


def _adapter(path, body):
    (path / "adapter.py").write_text(
        "def register(app):\n    app.add_source('crypto', poll=poll)\n\n" + body)


def test_check_reports_invalid_envelopes_and_common_mistakes(tmp_path):
    path = plugin_tools.scaffold(tmp_path, "crypto")
    _adapter(path, '''def poll(since_ms=None):
    ok = {"event_id": "c:1", "source": "other", "entities": [], "ts_ms": 1700000000,
          "payload": {"title": "no tag"}}
    return [ok, dict(ok), {"event_id": "c:2", "source": "crypto", "entities": [],
                           "ts_ms": "soon", "payload": {"title": "x"}},
            {"event_id": "c:3", "source": "crypto", "entities": [], "ts_ms": 1,
             "payload": {"url": "missing title"}}]
''')
    report = plugin_tools.check(path, entities_of=extract)
    assert not report["ok"]
    assert (report["envelopes"], report["valid"], report["invalid_total"]) == (4, 2, 2)
    problems = {bad["event_id"]: bad["problems"] for bad in report["invalid"]}
    assert problems["c:2"] == ["ts_ms not an integer"]
    assert "title" in problems["c:3"][0]
    text = " | ".join(report["warnings"])
    for expected in ("differs from plugin name", "duplicate event_id",
                     "epoch milliseconds", "no envelope produced entities"):
        assert expected in text, text


def test_check_reports_load_and_poll_failures_without_raising(tmp_path):
    assert "not found" in plugin_tools.check(tmp_path / "nope")["errors"][0]

    path = plugin_tools.scaffold(tmp_path, "crypto")
    _adapter(path, "def poll(since_ms=None):\n    raise RuntimeError('api down')\n")
    report = plugin_tools.check(path)
    assert not report["ok"] and report["errors"] == ["poll: RuntimeError: api down"]

    (path / "adapter.py").write_text("def register(app):\n    pass\n")
    assert "add_source('crypto'" in plugin_tools.check(path)["errors"][0]

    (path / "adapter.py").write_text("def (:\n")
    assert plugin_tools.check(path)["errors"][0].startswith("load: SyntaxError")

    (path / "schema.json").write_text("{broken")
    assert plugin_tools.check(path)["errors"][0].startswith("load: ")


def test_one_broken_plugin_does_not_stop_the_others(tmp_path):
    plugin_tools.scaffold(tmp_path, "good")
    bad = plugin_tools.scaffold(tmp_path, "bad")
    (bad / "adapter.py").write_text(
        "def register(app):\n    app.add_source('bad', poll=None)\n    raise RuntimeError('boom')\n")
    app = load_app([tmp_path])
    assert sorted(app.manifests) == ["good"]
    assert sorted(app.sources) == ["good"], "a failed register must not leave its source"
    [failure] = app.load_errors
    assert failure["path"].endswith("bad") and "boom" in failure["error"]


def test_cli_plugin_commands_and_json_exit_codes(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("RAT_PLUGINS_DIR", str(tmp_path))
    monkeypatch.setattr(cli, "default_plugin_roots", lambda: [tmp_path])
    assert main(["plugin", "new", "crypto"]) == 0
    assert main(["plugin", "new", "crypto"]) == 1
    capsys.readouterr()

    assert main(["plugin", "check", "crypto", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True

    assert main(["plugins", "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert [p["name"] for p in listed["plugins"]] == ["crypto"] and listed["errors"] == []

    (tmp_path / "crypto" / "schema.json").write_text("{broken")
    assert main(["plugin", "check", "crypto"]) == 1
    assert "FAILED" in capsys.readouterr().out
    assert main(["plugins", "--json"]) == 1
    assert len(json.loads(capsys.readouterr().out)["errors"]) == 1


def test_check_never_sends_or_moves_the_cursor(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "default_plugin_roots", lambda: [tmp_path])
    db = tmp_path / "cursors.db"
    monkeypatch.setenv("RAT_CURSOR_DB", str(db))
    monkeypatch.setattr(cli, "connect", lambda *a, **k: (_ for _ in ()).throw(
        AssertionError("check must not connect to the broker")))
    plugin_tools.scaffold(tmp_path, "crypto")
    assert main(["plugin", "check", "crypto", "--since-cursor"]) == 0
    assert not db.exists()


def test_running_producer_picks_up_a_new_plugin(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "RELOAD_CHECK_S", 0.01)
    plugin_tools.scaffold(tmp_path, "first", interval="1h")
    provisioned = []
    reload = reloader([tmp_path], provision=lambda app: provisioned.append(sorted(app.manifests)))
    producer, stop = FakeProducer(), threading.Event()
    worker = threading.Thread(
        target=run, args=(load_app([tmp_path]), Cursor(tmp_path / "c.db"), producer),
        kwargs={"stop": stop, "reload": reload})
    worker.start()
    try:
        # the hour-long wait must not hide a plugin added meanwhile
        plugin_tools.scaffold(tmp_path, "second", interval="1h")
        for _ in range(500):
            if any(topic == "events.second" for topic, *_ in producer.sent):
                break
            stop.wait(0.01)
    finally:
        stop.set()
        worker.join(timeout=5)
    assert not worker.is_alive()
    topics = [topic for topic, *_ in producer.sent]
    assert "events.first" in topics and "events.second" in topics
    # a half-written plugin may trigger one earlier reload that skips it
    assert provisioned[-1] == ["first", "second"]


def test_user_plugin_dir_is_the_default_target_and_wins(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("RAT_PLUGINS_DIR", raising=False)
    monkeypatch.delenv("RAT_ROOT", raising=False)
    monkeypatch.setenv("RAT_HOME", str(tmp_path / "rat"))
    user = tmp_path / "rat" / "plugins"
    assert cli.user_plugins_dir() == user
    assert cli.default_plugin_roots()[-1] == user

    assert main(["plugin", "new", "crypto"]) == 0  # creates ~/rat/plugins on demand
    assert (user / "crypto" / "adapter.py").is_file()
    capsys.readouterr()
    assert main(["plugins", "--json"]) == 0
    listed = {p["name"]: p["path"] for p in json.loads(capsys.readouterr().out)["plugins"]}
    assert listed["crypto"] == str(user / "crypto")

    # a user plugin named like a bundled one replaces it
    plugin_tools.scaffold(user, "hn", interval="1h")
    assert load_app().manifests["hn"]["interval"] == "1h"
