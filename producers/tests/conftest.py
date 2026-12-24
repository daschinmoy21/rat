import pytest


@pytest.fixture(autouse=True)
def isolated_rat_env(tmp_path, monkeypatch):
    """Tests must not read the machine's service env file or share its
    health state and heartbeat."""
    monkeypatch.setenv("RAT_ENV_FILE", str(tmp_path / "no-env-file"))
    # The status/dlq/producer tests written for the JVM stack keep covering
    # it; Iggy tests select their backend themselves.
    monkeypatch.setenv("RAT_BROKER", "kafka")
    monkeypatch.setenv("RAT_HEALTH_STATE", str(tmp_path / "health-state.json"))
    monkeypatch.setenv("RAT_HEARTBEAT", str(tmp_path / "heartbeat.json"))
    monkeypatch.setattr("rat_producers.cli.BROKER_RETRY_S", 0)
