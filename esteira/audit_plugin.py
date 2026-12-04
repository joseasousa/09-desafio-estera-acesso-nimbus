"""Plugin ADK de auditoria para registrar hooks de execução na trilha do pedido."""

from __future__ import annotations

from typing import Any

from google.adk.plugins.base_plugin import BasePlugin

from esteira.storage import EsteiraStorage, storage as default_storage


def _extrair_pedido_id(context: Any) -> str | None:
    if context is None:
        return None
    state = getattr(context, "state", None)
    if state is not None:
        pid = state.get("pedido_id")
        if pid:
            return str(pid)
    session = getattr(context, "session", None)
    if session is not None:
        if getattr(session, "state", None) and session.state.get("pedido_id"):
            return str(session.state["pedido_id"])
        if getattr(session, "id", None):
            return str(session.id)
    inv_ctx = getattr(context, "_invocation_context", None)
    if inv_ctx is not None and getattr(inv_ctx, "session", None) is not None:
        return str(inv_ctx.session.id)
    return None


class AuditPlugin(BasePlugin):
    """Plugin ADK que audita chamadas de ferramentas (ex: MCP) e ciclo de vida dos nós/agentes.

    Complementa o registro explícito feito nos nós do workflow e no cliente HTTP,
    pois no ADK 2 a saída estruturada de um agente não chega ao plugin como saída de nó.
    """

    def __init__(self, store: EsteiraStorage | None = None) -> None:
        super().__init__(name="nimbus_audit_plugin")
        self._storage = store or default_storage

    async def after_tool_callback(
        self,
        *,
        tool: Any,
        tool_args: dict[str, Any],
        tool_context: Any,
        result: dict[str, Any],
    ) -> dict[str, Any] | None:
        pedido_id = _extrair_pedido_id(tool_context)
        if pedido_id:
            nome_tool = getattr(tool, "name", str(tool))
            self._storage.registrar_trilha(
                pedido_id,
                "ferramenta_agente",
                {
                    "ferramenta": nome_tool,
                    "argumentos": tool_args,
                    "resultado": _resumir_valor(result),
                },
            )
        return None

    async def on_tool_error_callback(
        self,
        *,
        tool: Any,
        tool_args: dict[str, Any],
        tool_context: Any,
        error: Exception,
    ) -> dict[str, Any] | None:
        pedido_id = _extrair_pedido_id(tool_context)
        if pedido_id:
            nome_tool = getattr(tool, "name", str(tool))
            self._storage.registrar_trilha(
                pedido_id,
                "erro_ferramenta_agente",
                {
                    "ferramenta": nome_tool,
                    "argumentos": tool_args,
                    "erro": str(error),
                },
            )
        return None


def _resumir_valor(valor: Any) -> Any:
    if isinstance(valor, (str, int, float, bool)) or valor is None:
        return valor
    if isinstance(valor, dict):
        return {str(k): _resumir_valor(v) for k, v in valor.items()}
    if isinstance(valor, list):
        return [_resumir_valor(v) for v in valor]
    return str(valor)
