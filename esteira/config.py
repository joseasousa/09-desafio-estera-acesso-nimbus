"""Configurações da esteira de acessos da Nimbus."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

RAIZ_PROJETO = Path(__file__).resolve().parent.parent
load_dotenv(RAIZ_PROJETO / ".env")

CAMINHO_POLITICA = RAIZ_PROJETO / "dados" / "politica.json"

GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
NIMBUS_SISTEMAS_URL = os.environ.get("NIMBUS_SISTEMAS_URL", "http://localhost:8100").rstrip("/")
NIMBUS_DIRETORIO_MCP_URL = os.environ.get("NIMBUS_DIRETORIO_MCP_URL", "http://localhost:8765/mcp")

_db_env = os.environ.get("ESTEIRA_DB_PATH", "var/esteira.db")
CAMINHO_DB = Path(_db_env) if Path(_db_env).is_absolute() else (RAIZ_PROJETO / _db_env)

APP_NAME = "nimbus_esteira"
USER_ID_PADRAO = "rh"
