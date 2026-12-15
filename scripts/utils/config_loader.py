"""Utilitário para carregamento seguro de configuração YAML com expansão de variáveis."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml

_ENV_VAR_PATTERN = re.compile(r"\$\{([A-Za-z0-9_]+)(?::-(.*?))?\}")


def _expand_env_vars(value: str) -> str:
    """Expande placeholders ``${VAR}`` e ``${VAR:-default}`` usando ``os.environ``."""

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        default = match.group(2) if match.group(2) is not None else ""
        return os.environ.get(key, default)

    return _ENV_VAR_PATTERN.sub(_replace, value)


def _walk_and_expand(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _walk_and_expand(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_walk_and_expand(item) for item in obj]
    if isinstance(obj, str):
        return _expand_env_vars(obj)
    return obj


def load_pipeline_config(path: str | Path) -> dict[str, Any]:
    """Carrega um arquivo YAML e expande variáveis de ambiente com ``yaml.safe_load``."""
    config_path = Path(path)
    with config_path.open("r", encoding="utf-8") as fh:
        raw_content = fh.read()

    # Expande strings após o parse YAML para evitar injeção estrutural via env vars.
    loaded = yaml.safe_load(raw_content)
    if loaded is None:
        return {}
    if not isinstance(loaded, dict):
        raise ValueError(f"Configuração YAML inválida em {config_path}: esperado objeto na raiz.")
    return _walk_and_expand(loaded)
