"""API HTTP FastAPI da esteira de acessos da Nimbus (http://localhost:8000)."""

from __future__ import annotations

from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from esteira.runner import (
    EsteiraRunner,
    PedidoNaoEncontradoError,
    PendenciaInvalidaError,
)

HOST = "127.0.0.1"
PORTA = 8000

app = FastAPI(
    title="Esteira de Acessos da Nimbus",
    description="API de admissão e desligamento automatizados com Google ADK 2, MCP e aprovação humana.",
)

_runner: EsteiraRunner | None = None


def obter_runner() -> EsteiraRunner:
    global _runner
    if _runner is None:
        _runner = EsteiraRunner()
    return _runner


class CorpoAbrirPedido(BaseModel):
    texto: str = Field(min_length=1)


class CorpoResponderPendencia(BaseModel):
    pendencia_id: str = Field(min_length=1)
    resposta: dict[str, Any]


@app.post("/pedidos", status_code=201)
async def abrir_pedido(corpo: CorpoAbrirPedido) -> dict[str, Any]:
    return await obter_runner().abrir_pedido(corpo.texto)


@app.post("/pedidos/{pedido_id}/respostas", status_code=200)
async def responder_pendencia(pedido_id: str, corpo: CorpoResponderPendencia) -> dict[str, Any]:
    try:
        return await obter_runner().responder_pendencia(
            pedido_id=pedido_id,
            pendencia_id=corpo.pendencia_id,
            resposta=corpo.resposta,
        )
    except PedidoNaoEncontradoError as erro:
        raise HTTPException(status_code=404, detail=str(erro)) from erro
    except PendenciaInvalidaError as erro:
        raise HTTPException(status_code=409, detail=str(erro)) from erro


@app.get("/pedidos/{pedido_id}", status_code=200)
async def consultar_pedido(pedido_id: str) -> dict[str, Any]:
    try:
        return obter_runner().consultar_pedido(pedido_id)
    except PedidoNaoEncontradoError as erro:
        raise HTTPException(status_code=404, detail=str(erro)) from erro


@app.get("/pedidos/{pedido_id}/trilha", status_code=200)
async def consultar_trilha(pedido_id: str) -> list[dict[str, Any]]:
    try:
        return obter_runner().consultar_trilha(pedido_id)
    except PedidoNaoEncontradoError as erro:
        raise HTTPException(status_code=404, detail=str(erro)) from erro


def main() -> None:
    print(f"Esteira de Acessos da Nimbus em http://localhost:{PORTA}")
    uvicorn.run(app, host=HOST, port=PORTA)


if __name__ == "__main__":
    main()
