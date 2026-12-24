# Working on rat as an agent

rat pulls events from sources (plugins), sends them through a broker, and
correlates events from different sources that mention the same entity within
10 minutes. Architecture: [docs/architecture.md](docs/architecture.md),
Rust stack: [docs/rust-migration.md](docs/rust-migration.md).

Run commands as `uv run rat ...` (inside `nix develop` if `uv` is missing).
Every command below takes `--json`; use it and read the exit code.

## Add a source

A source is a plugin: a directory with `plugin.toml`, `schema.json` and
`adapter.py`. Reference: [docs/plugins.md](docs/plugins.md).

```bash
uv run rat plugin new <name>             # scaffold in ~/rat/plugins/<name>/
# edit adapter.py (the fetch), schema.json (payload shape), plugin.toml (interval, entity fields)
uv run rat plugin check <name> --json    # dry run: nothing sent, cursor untouched
uv run rat plugins --json                # loaded plugins, plus any that failed and why
```

Repeat edit and `check` until `"ok": true` with no warnings you cannot
explain. A running `rat run` loads the new plugin within a few seconds and
creates its topics; there is nothing to restart.

Rules an adapter must follow:

- `register(app)` calls `app.add_source("<name>", poll=poll)`.
- `poll(since_ms)` returns envelopes with `event_id` (stable, unique),
  `source` (the plugin name), `entities` (`[]`, core fills it), `ts_ms`
  (event time, integer milliseconds) and `payload` (an object matching
  `schema.json`).
- Skip items with `ts_ms <= since_ms` and return the rest oldest first.
- Entities come from the payload fields listed in `[entities].from_fields`.
  The default extractor only finds cashtags (`$AAPL`). An event with no
  entities is stored raw and never correlated.
- Use timeouts on every network call. Do not write files or keep state:
  the cursor is the only state.

## Run it and check it

`rat` is the one command for the whole stack. systemd runs the pieces and
restarts one that crashes; a watchdog timer runs `rat health --fix` every
minute and restarts a piece that is running but stuck.

```bash
./deploy/install.sh --broker iggy --start   # once: install and start the services + watchdog
uv run rat up | down | restart [piece]      # piece: broker, producers, engine; a piece you take down stays down
uv run rat health --json                    # exit 1 when a piece is down or stuck
uv run rat health --fix                     # same, and restart what failed
uv run rat logs engine -n 100               # journal for one piece (or all)
uv run rat status --json                    # per-source cursor and age, DLQ depth, sink size
uv run rat dlq --json --n 5                 # recent rejected rows and the reason
uv run rat sql --format jsonl 'SELECT entity, count(*) n FROM correlated GROUP BY entity ORDER BY n DESC LIMIT 20'
uv run rat sql --format jsonl 'SELECT source, count(*) n FROM rat_events GROUP BY source'
```

`rat health` checks: each service is active; the broker answers; the engine
is committing whenever the broker holds unread input; the producer loop has a
recent heartbeat; and it warns about a source whose poll keeps failing, a DLQ
that grew, spooled rows, low disk, and plugins that did not load. `fail`
means a piece is down, stuck, or keeps exiting; `warn` means look, but nothing
is restarted. Exit code 3 means the check itself crashed.

Tables: `correlated(entity, a_id, b_id, ts_ms, dt)` and
`rat_events(event_id, entities, ts_ms, payload, dt, source)` (events without
entities only). `rat sql`, `rat query` and `rat engine <args>` pass through
to the `rat-rs` binary.

## Do not

- Run `rat run --once` to test a plugin: it sends real events and moves the
  cursor. Use `rat plugin check`.
- Delete the engine checkpoint or the sink, or point two engines at one sink.
- Edit bundled plugins in `plugins/` to customise them: put a plugin with the
  same name in `~/rat/plugins/`, which overrides it.

## Checks before finishing

```bash
uv run ruff check producers/ && uv run pytest producers/tests/ -q
cargo fmt --all -- --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked --workspace
```
