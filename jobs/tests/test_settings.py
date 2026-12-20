"""tests for reading the settings from the environment."""

from __future__ import annotations

from pathlib import Path

import pytest

from kloudkart.settings import load_settings, load_topic_settings


def test_defaults_match_the_container_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    """with nothing set, the paths are the ones docker-compose.yml mounts."""
    for name in ("LANDING_DIR", "CHECKPOINT_DIR", "STREAM_NAME", "SCOREBOARD_TABLE"):
        monkeypatch.delenv(name, raising=False)
    settings = load_settings()
    assert settings.landing_dir == Path("/opt/kloudkart/landing")
    assert settings.archive_dir == Path("/opt/kloudkart/landing/_archive")
    assert settings.checkpoint_path == Path("/opt/kloudkart/checkpoints/events_v3")
    assert settings.scoreboard_table == "scoreboard_v3"


def test_new_stream_name_gets_its_own_checkpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """a new stream name never reuses the old stream's checkpoint folder."""
    monkeypatch.setenv("CHECKPOINT_DIR", "/cp")
    monkeypatch.setenv("STREAM_NAME", "events_v2")
    assert load_settings().checkpoint_path == Path("/cp/events_v2")


@pytest.mark.parametrize("value", ["0", "-5", "ten", "2.5"])
def test_bad_numbers_stop_loudly(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """a setting that is not a positive whole number stops the job with its name."""
    monkeypatch.setenv("TRIGGER_SECONDS", value)
    with pytest.raises(ValueError, match="TRIGGER_SECONDS"):
        load_settings()


@pytest.mark.parametrize("value", ["Events", "events-v2", "v2; drop table events", "../x"])
def test_odd_stream_names_are_refused(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """a stream name becomes a folder and a database value, so only plain names pass."""
    monkeypatch.setenv("STREAM_NAME", value)
    with pytest.raises(ValueError, match="STREAM_NAME"):
        load_settings()


def test_scoreboard_table_and_stop_file(monkeypatch: pytest.MonkeyPatch) -> None:
    """the scoreboard table can be switched, and each stream has its own stop file."""
    monkeypatch.setenv("CHECKPOINT_DIR", "/cp")
    monkeypatch.setenv("STREAM_NAME", "events_v2")
    monkeypatch.setenv("SCOREBOARD_TABLE", "scoreboard_v2")
    settings = load_settings()
    assert settings.scoreboard_table == "scoreboard_v2"
    assert settings.stop_file == Path("/cp/events_v2.stop")


def test_odd_table_names_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """the table name becomes part of the sql, so only plain names pass."""
    monkeypatch.setenv("SCOREBOARD_TABLE", "scoreboard; drop table events")
    with pytest.raises(ValueError, match="SCOREBOARD_TABLE"):
        load_settings()


def test_a_kafka_stream_reads_the_topic(monkeypatch: pytest.MonkeyPatch) -> None:
    """a stream named kafka_... reads the topic docker-compose names; others read the folder."""
    for name in ("KAFKA_TOPIC", "KAFKA_BOOTSTRAP", "MAX_OFFSETS_PER_TRIGGER"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("STREAM_NAME", "kafka_v1")
    assert load_settings().source == "kafka"
    topic = load_topic_settings()
    assert (topic.bootstrap, topic.topic, topic.max_offsets_per_trigger) == (
        "redpanda:9092",
        "shopper-events",
        5000,
    )
    monkeypatch.setenv("STREAM_NAME", "events_v4")
    assert load_settings().source == "folder"


def test_a_topic_stream_resumes_only_when_told(monkeypatch: pytest.MonkeyPatch) -> None:
    """without RESUME_FROM a new topic stream starts at the oldest message kept."""
    monkeypatch.delenv("RESUME_FROM", raising=False)
    assert not load_topic_settings().resume_from
    monkeypatch.setenv("RESUME_FROM", "kafka_v1")
    assert load_topic_settings().resume_from == "kafka_v1"


def test_odd_resume_from_names_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """RESUME_FROM is a stream name that reaches the sql, so it is held to the same form."""
    monkeypatch.setenv("RESUME_FROM", "kafka_v1; drop table events")
    with pytest.raises(ValueError, match="RESUME_FROM"):
        load_topic_settings()
