# rat

Python source plugins → Apache Iggy → Rust correlation engine → partitioned Parquet.
Query the output with Apache DataFusion, in the same Rust binary. The Rust
stack needs no JVM. Existing Python adapters and their manifests keep working.

[Rust migration and quickstart](docs/rust-migration.md) ·
[CLI reference](docs/rust-interface.md) · [Iggy protocol](docs/iggy-interface.md) ·
[resource measurements](docs/resource-comparison.md) ·
[Python versus Lua](docs/python-vs-lua.md) · [plugins](docs/plugins.md)

```bash
# Rust 1.97+, Python 3.12+, uv, Podman + podman-compose (all in `nix develop`)
uv sync --frozen
cargo build --locked --release -p rat-rs
./deploy/install.sh --start      # broker, producers, engine and a watchdog as systemd user services
uv run rat health                # every piece, and whether it is doing its job
uv run rat query                 # latest raw events and correlations
uv run rat sql 'SELECT entity, count(*) AS n FROM correlated GROUP BY entity ORDER BY n DESC LIMIT 20'
uv run rat dash                  # live web view on http://127.0.0.1:8765
```

`rat` is the one command: `up`, `down`, `restart`, `logs`, `health`, `status`,
`dlq`, `sql`, and `plugin new` / `plugin check` for adding a source. Most take
`--json`. To add your own source, run `uv run rat plugin new <name>` and edit
the files it creates in `~/rat/plugins/<name>/`; a running producer picks it
up without a restart. Agents: see [AGENTS.md](AGENTS.md).

To run the pieces by hand instead of as services: `./scripts/iggy-up.sh`,
then `target/release/rat-rs consume` and `uv run rat run` in two terminals
with the same `RAT_SINK_DIR`.

The original Kafka/Spark/HDFS/Hive implementation remains under `spark/`,
`hive/`, and `infra/{kafka,hadoop,hive}/` for comparison and existing cluster
users. Its [getting started guide](GETSTARTED.md) and [deployment guide](deploy/README.md)
describe that legacy stack; select it with `RAT_BROKER=kafka` and
`./deploy/install.sh --broker kafka`. Local Parquet replaces single-node HDFS; it does
not provide HDFS replication or HiveServer2 compatibility.
