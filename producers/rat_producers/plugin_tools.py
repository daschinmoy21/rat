"""Authoring tools for source plugins: scaffold one, and dry-run one.

Both are safe to call from an agent loop: `scaffold` only creates a new
directory, and `check` never touches the broker or the cursor database.
"""

import re
import time
from pathlib import Path

from rat_producers.app import App
from rat_producers.extract import extract_entities
from rat_producers.loader import load_plugin_dir
from rat_producers.schema import check as check_envelope

NAME = re.compile(r"^[a-z0-9][a-z0-9_-]*$")

_MANIFEST = '''name = "{name}"
topic = "events.{name}"
interval = "{interval}"

[payload]
schema = "schema.json"

# Payload fields whose text is scanned for entities. The default extractor
# finds cashtags ($AAPL); register your own with app.add_extractor to change
# that. Events with no entities are stored raw and never correlated.
[entities]
from_fields = ["title"]
'''

_SCHEMA = '''{
  "type": "object",
  "required": ["title"],
  "properties": {
    "title": {"type": "string"},
    "url": {"type": "string"}
  }
}
'''

_ADAPTER = '''"""{name} source plugin. Check it with: rat plugin check {name}"""

import time

from rat_producers.extract import extract_entities


def register(app):
    app.add_source("{name}", poll=poll)
    app.add_extractor("{name}", extract_entities)


def poll(since_ms=None):
    """Return new envelopes, oldest first. `since_ms` is the ts_ms of the last
    envelope already sent (None on the first poll): skip anything at or
    before it, or it is sent again."""
    items = _fetch()
    envelopes = []
    for item in items:
        ts_ms = item["ts_ms"]
        if since_ms is not None and ts_ms <= since_ms:
            continue
        envelopes.append({{
            "event_id": f"{name}:{{item['id']}}",  # stable and unique per item
            "source": "{name}",                   # must equal the plugin name
            "entities": [],                       # filled in by core
            "ts_ms": ts_ms,                       # event time, integer milliseconds
            "payload": {{"title": item["title"], "url": item.get("url", "")}},
        }})
    envelopes.sort(key=lambda e: e["ts_ms"])
    return envelopes


def _fetch():
    """Replace with the real fetch (urllib.request, timeout=10)."""
    return [{{"id": "example", "ts_ms": int(time.time() * 1000),
             "title": "$AAPL example item", "url": "https://example.com"}}]
'''


def scaffold(root: Path, name: str, interval: str = "5m") -> Path:
    """Create <root>/<name>/ with a working plugin.toml, schema.json and
    adapter.py. Refuses to overwrite an existing directory."""
    if not NAME.match(name):
        raise ValueError(f"plugin name {name!r} must match {NAME.pattern}")
    if not re.match(r"^\d+[smh]$", interval):
        raise ValueError(f"interval {interval!r} must look like 60s/5m/1h")
    path = Path(root) / name
    if path.exists():
        raise FileExistsError(f"{path} already exists")
    path.mkdir(parents=True)
    (path / "plugin.toml").write_text(_MANIFEST.format(name=name, interval=interval))
    (path / "schema.json").write_text(_SCHEMA)
    (path / "adapter.py").write_text(_ADAPTER.format(name=name))
    return path


def check(path: Path, since_ms=None, sample=3, entities_of=None) -> dict:
    """Load one plugin directory and poll it once, without sending anything
    or moving its cursor. Returns a JSON-ready report; report["ok"] is False
    when the plugin cannot load, the poll fails, or any envelope is invalid.

    `entities_of(manifest, envelope, extractor)` is the core extraction step
    (cli.extract), passed in to keep this module free of the CLI."""
    path = Path(path)
    report = {"path": str(path), "ok": False, "name": None, "topic": None,
              "interval": None, "errors": [], "warnings": [], "envelopes": 0,
              "valid": 0, "invalid": [], "with_entities": 0, "sample": []}
    if not (path / "plugin.toml").is_file():
        report["errors"].append(f"{path / 'plugin.toml'} not found")
        return report
    app = App()
    try:
        load_plugin_dir(app, path)
    except Exception as err:  # noqa: BLE001 - any load failure is the finding
        report["errors"].append(f"load: {type(err).__name__}: {err}")
        return report
    [(name, manifest)] = app.manifests.items()
    report.update(name=name, topic=manifest["topic"], interval=manifest["interval"])
    poll = app.sources.get(name)
    if poll is None:
        report["errors"].append(
            f"adapter.py must call app.add_source({name!r}, poll=...) in register(app); "
            f"registered sources: {sorted(app.sources) or 'none'}")
        return report
    started = time.monotonic()
    try:
        envelopes = list(poll(since_ms))
    except Exception as err:  # noqa: BLE001 - report it, do not crash the CLI
        report["errors"].append(f"poll: {type(err).__name__}: {err}")
        return report
    report["poll_seconds"] = round(time.monotonic() - started, 3)
    report["envelopes"] = len(envelopes)
    extractor = app.extractors.get(name, extract_entities)
    validator = app.schemas.get(name)
    seen, duplicates, stamps, previous_ts, unsorted = set(), 0, [], None, False
    for env in envelopes:
        problems = []
        if isinstance(env, dict):
            try:
                env["entities"] = entities_of(manifest, env, extractor) if entities_of else []
            except Exception as err:  # noqa: BLE001
                problems.append(f"entity extraction: {type(err).__name__}: {err}")
        problems.extend(check_envelope(env, validator))
        if problems:
            if len(report["invalid"]) < 20:
                report["invalid"].append({
                    "event_id": env.get("event_id") if isinstance(env, dict) else None,
                    "problems": problems})
            continue
        report["valid"] += 1
        if env["source"] != name:
            report["warnings"].append(
                f"{env['event_id']}: source {env['source']!r} differs from plugin name {name!r}")
        if env["event_id"] in seen:
            duplicates += 1
        seen.add(env["event_id"])
        if env["entities"]:
            report["with_entities"] += 1
        if previous_ts is not None and env["ts_ms"] < previous_ts:
            unsorted = True
        previous_ts = env["ts_ms"]
        stamps.append(env["ts_ms"])
        if since_ms is not None and env["ts_ms"] <= since_ms:
            report["warnings"].append(
                f"{env['event_id']}: ts_ms is not after since_ms; it would be sent again")
        if len(report["sample"]) < sample:
            report["sample"].append(env)
    invalid_total = report["envelopes"] - report["valid"]
    report["invalid_total"] = invalid_total
    if stamps:
        report["ts_ms_min"], report["ts_ms_max"] = min(stamps), max(stamps)
        now_ms = time.time() * 1000
        # seconds or microseconds instead of milliseconds is the usual mistake
        if max(stamps) < 10**11 or min(stamps) > now_ms + 86_400_000:
            report["warnings"].append(
                "ts_ms does not look like epoch milliseconds near the present")
    if duplicates:
        report["warnings"].append(f"{duplicates} duplicate event_id values in one poll")
    if unsorted:
        report["warnings"].append(
            "envelopes are not sorted by ts_ms; the cursor only moves forward, "
            "so return them oldest first")
    if report["valid"] and not report["with_entities"]:
        report["warnings"].append(
            "no envelope produced entities: these events are stored raw and never "
            "correlated; check [entities].from_fields")
    if not envelopes:
        report["warnings"].append("poll returned no envelopes")
    report["warnings"] = report["warnings"][:20]
    report["ok"] = invalid_total == 0
    return report


def files_signature(roots) -> tuple:
    """Changes whenever a plugin file is added, removed or edited."""
    sig = []
    for root in roots:
        for d in sorted(Path(root).glob("*/")):
            for name in ("plugin.toml", "schema.json", "adapter.py"):
                try:
                    st = (d / name).stat()
                except OSError:
                    continue
                sig.append((str(d / name), st.st_mtime_ns, st.st_size))
    return tuple(sig)
