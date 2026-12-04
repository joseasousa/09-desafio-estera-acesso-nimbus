"""Orquestrador do Runner ADK, App e sessões persistentes em SQLite."""

from __future__ import annotations

import logging
import uuid
from typing import Any

from google.adk import Runner
from google.adk.apps import App
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.adk.workflow.utils._workflow_hitl_utils import create_request_input_response
from google.genai import types

from esteira.audit_plugin import AuditPlugin
from esteira.config import APP_NAME, CAMINHO_DB, USER_ID_PADRAO
from esteira.storage import EsteiraStorage, storage as default_storage
from esteira.workflow import criar_workflow

logger = logging.getLogger(__name__)


class PedidoNaoEncontradoError(LookupError):
    """Pedido inexistente."""


class PendenciaInvalidaError(ValueError):
    """Pendência não existe, já foi respondida ou não corresponde à pendência ativa."""


def _formatar_resposta_pedido(registro: dict[str, Any]) -> dict[str, Any]:
    return {
        "pedido_id": registro["pedido_id"],
        "situacao": registro["situacao"],
        "pendencia": registro["pendencia"],
        "pedido": registro["pedido"],
        "acessos": registro["acessos"],
    }


class EsteiraRunner:
    """Gerencia a execução e retomada persistente do Workflow da esteira via Google ADK."""

    def __init__(self, store: EsteiraStorage | None = None) -> None:
        self._storage = store or default_storage
        CAMINHO_DB.parent.mkdir(parents=True, exist_ok=True)
        caminho_sessoes = CAMINHO_DB.with_name(f"{CAMINHO_DB.stem}_sessions{CAMINHO_DB.suffix}")
        self._session_service = SqliteSessionService(db_path=str(caminho_sessoes))
        self._workflow = criar_workflow()
        self._app = App(
            name=APP_NAME,
            root_agent=self._workflow,
            plugins=[AuditPlugin(store=self._storage)],
        )
        self._runner = Runner(
            app=self._app,
            session_service=self._session_service,
        )

    async def abrir_pedido(self, texto: str) -> dict[str, Any]:
        pedido_id = str(uuid.uuid4())
        session_id = pedido_id
        self._storage.criar_pedido(pedido_id, session_id)
        self._storage.registrar_trilha(pedido_id, "pedido_recebido", {"texto": texto})

        await self._session_service.create_session(
            app_name=APP_NAME,
            user_id=USER_ID_PADRAO,
            session_id=session_id,
            state={
                "pedido_id": pedido_id,
                "texto_original": texto,
                "historico_rh": [],
                "rh_iteracao": 0,
            },
        )

        mensagem = types.Content(
            role="user",
            parts=[types.Part.from_text(text=texto)],
        )
        await self._executar_turno(pedido_id, session_id, mensagem)
        registro = self._storage.obter_pedido(pedido_id)
        assert registro is not None
        return _formatar_resposta_pedido(registro)

    async def responder_pendencia(
        self,
        pedido_id: str,
        pendencia_id: str,
        resposta: dict[str, Any],
    ) -> dict[str, Any]:
        registro = self._storage.obter_pedido(pedido_id)
        if registro is None:
            raise PedidoNaoEncontradoError(f"Pedido '{pedido_id}' não encontrado.")

        pendencia_atual = registro.get("pendencia")
        if (
            registro["situacao"] != "aguardando_resposta"
            or not pendencia_atual
            or pendencia_atual.get("id") != pendencia_id
            or self._storage.pendencia_ja_respondida(pedido_id, pendencia_id)
        ):
            raise PendenciaInvalidaError(
                f"Não existe pendência aberta com id '{pendencia_id}' no pedido '{pedido_id}'."
            )

        if not self._storage.marcar_pendencia_respondida(pedido_id, pendencia_id):
            raise PendenciaInvalidaError(
                f"Pendência '{pendencia_id}' do pedido '{pedido_id}' já foi respondida."
            )

        # Limpa pendência atual antes de retomar; caso outra pendência seja aberta, o nó a gravará novamente.
        self._storage.atualizar_pedido(pedido_id, pendencia=None)

        parte_resposta = create_request_input_response(
            interrupt_id=pendencia_id,
            response=resposta,
        )
        mensagem = types.Content(role="user", parts=[parte_resposta])

        await self._executar_turno(pedido_id, registro["session_id"], mensagem)
        atualizado = self._storage.obter_pedido(pedido_id)
        assert atualizado is not None
        return _formatar_resposta_pedido(atualizado)

    def consultar_pedido(self, pedido_id: str) -> dict[str, Any]:
        registro = self._storage.obter_pedido(pedido_id)
        if registro is None:
            raise PedidoNaoEncontradoError(f"Pedido '{pedido_id}' não encontrado.")
        return _formatar_resposta_pedido(registro)

    def consultar_trilha(self, pedido_id: str) -> list[dict[str, Any]]:
        if self._storage.obter_pedido(pedido_id) is None:
            raise PedidoNaoEncontradoError(f"Pedido '{pedido_id}' não encontrado.")
        return self._storage.obter_trilha(pedido_id)

    async def _executar_turno(
        self,
        pedido_id: str,
        session_id: str,
        mensagem: types.Content,
    ) -> None:
        try:
            async for _event in self._runner.run_async(
                user_id=USER_ID_PADRAO,
                session_id=session_id,
                new_message=mensagem,
            ):
                pass
        except Exception as erro:
            logger.exception("Erro ao executar workflow do pedido %s", pedido_id)
            self._storage.registrar_trilha(
                pedido_id,
                "erro_execucao",
                {"tipo": type(erro).__name__, "mensagem": str(erro)},
            )
            self._storage.atualizar_pedido(pedido_id, situacao="falhou", pendencia=None)
