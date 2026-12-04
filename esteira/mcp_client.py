"""Cliente MCP (Streamable HTTP) para consultar o diretório corporativo da Nimbus.

Toda consulta a times, gestores, cargos, níveis e colaboradores passa por este
cliente, nunca lendo `dados/diretorio.json` diretamente.
"""

from __future__ import annotations

import json
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from esteira.config import NIMBUS_DIRETORIO_MCP_URL


def _extrair_json_resultado(resultado: Any) -> dict[str, Any]:
    structured = getattr(resultado, "structuredContent", None)
    if isinstance(structured, dict):
        if "result" in structured and isinstance(structured["result"], dict):
            return structured["result"]
        return structured

    for item in getattr(resultado, "content", []) or []:
        texto = getattr(item, "text", None)
        if texto:
            try:
                parsed = json.loads(texto)
                if isinstance(parsed, dict):
                    return parsed
                return {"resultado": parsed}
            except json.JSONDecodeError:
                return {"texto": texto}
    return {}


async def chamar_ferramenta_mcp(
    nome: str,
    argumentos: dict[str, Any] | None = None,
    *,
    url: str = NIMBUS_DIRETORIO_MCP_URL,
) -> dict[str, Any]:
    """Executa uma ferramenta no servidor MCP do diretório da Nimbus."""
    async with streamable_http_client(url) as (read_stream, write_stream, _):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            resultado = await session.call_tool(nome, argumentos or {})
            return _extrair_json_resultado(resultado)


async def listar_times() -> list[dict[str, Any]]:
    dados = await chamar_ferramenta_mcp("listar_times")
    return list(dados.get("times", []))


async def consultar_time(nome_ou_id: str) -> dict[str, Any]:
    return await chamar_ferramenta_mcp("consultar_time", {"nome_ou_id": nome_ou_id})


async def listar_cargos() -> dict[str, Any]:
    return await chamar_ferramenta_mcp("listar_cargos")


async def consultar_colaborador(nome_ou_email: str) -> dict[str, Any]:
    return await chamar_ferramenta_mcp("consultar_colaborador", {"nome_ou_email": nome_ou_email})
