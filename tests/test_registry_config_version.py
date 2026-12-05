"""Tests for the validator version sent to the registry."""

from validator.api import registry_config


def test_get_validator_version_prefers_build_version(monkeypatch, tmp_path):
    version_file = tmp_path / "VERSION"
    version_file.write_text("0.2.14\n", encoding="utf-8")
    monkeypatch.setattr(registry_config, "_VERSION_FILE", version_file)
    monkeypatch.setenv("VALIDATOR_VERSION", "0.3.3")

    assert registry_config.get_validator_version() == "0.3.3"


def test_get_validator_version_falls_back_to_version_file(monkeypatch, tmp_path):
    version_file = tmp_path / "VERSION"
    version_file.write_text("0.3.3\n", encoding="utf-8")
    monkeypatch.setattr(registry_config, "_VERSION_FILE", version_file)
    monkeypatch.delenv("VALIDATOR_VERSION", raising=False)

    assert registry_config.get_validator_version() == "0.3.3"


def test_get_validator_version_ignores_empty_build_version(monkeypatch, tmp_path):
    version_file = tmp_path / "VERSION"
    version_file.write_text("0.3.3\n", encoding="utf-8")
    monkeypatch.setattr(registry_config, "_VERSION_FILE", version_file)
    monkeypatch.setenv("VALIDATOR_VERSION", "  ")

    assert registry_config.get_validator_version() == "0.3.3"


def test_get_validator_version_returns_unknown_when_no_source_exists(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(registry_config, "_VERSION_FILE", tmp_path / "VERSION")
    monkeypatch.delenv("VALIDATOR_VERSION", raising=False)

    assert registry_config.get_validator_version() == "unknown"
