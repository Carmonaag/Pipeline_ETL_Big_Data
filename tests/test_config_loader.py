from pathlib import Path

from scripts.utils.config_loader import load_pipeline_config


def test_load_pipeline_config_expands_env_and_defaults(tmp_path, monkeypatch):
    cfg_file = tmp_path / "pipeline.yaml"
    cfg_file.write_text(
        (
            "general:\n"
            "  env: '${ENV:-development}'\n"
            "loading:\n"
            "  project: '${GCP_PROJECT_ID}'\n"
            "  missing: '${UNSET_VAR}'\n"
        ),
        encoding="utf-8",
    )

    monkeypatch.setenv("GCP_PROJECT_ID", "proj-123")
    monkeypatch.delenv("ENV", raising=False)
    monkeypatch.delenv("UNSET_VAR", raising=False)

    loaded = load_pipeline_config(cfg_file)
    assert loaded["general"]["env"] == "development"
    assert loaded["loading"]["project"] == "proj-123"
    assert loaded["loading"]["missing"] == ""


def test_repo_pipeline_config_loads_cleanly(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-proj")
    repo_cfg = Path(__file__).resolve().parents[1] / "dags" / "config" / "pipeline_config.yaml"
    loaded = load_pipeline_config(repo_cfg)
    assert loaded["general"]["project_name"] == "Pipeline ETL para Big Data"
    assert loaded["loading"]["bigquery"]["project_id"] == "demo-proj"
