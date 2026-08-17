from pathlib import Path

import pytest

from movies_pipeline.config import load_config


def test_load_project_config():
    config = load_config(Path("config/pipeline.yaml"))
    assert config.azure["storage_account"] == "armengdados"
    assert config.paths["source"].startswith("abfss://movies@")
    assert config.pipeline["mode"] == "full"


def test_rejects_missing_sections(tmp_path):
    path = tmp_path / "bad.yaml"
    path.write_text("azure: {}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Seções ausentes"):
        load_config(path)

