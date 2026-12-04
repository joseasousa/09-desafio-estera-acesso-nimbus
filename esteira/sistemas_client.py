"""Cliente HTTP resiliente e estritamente idempotente para os quatro sistemas da Nimbus.

Garante que nenhuma escrita produza efeito `duplicado` no registro dos sistemas,
mesmo diante de falhas `indisponivel` (503) e `grava_e_falha` (504):
- E-mail: trata 201 e 409 como sucesso.
- GitHub: PUT é idempotente por natureza (200).
- Chat: envia sempre a mesma `Idempotency-Key` determinística em todas as tentativas.
- Nuvem: consulta `GET /nuvem/papeis?email=...` antes de cada `POST` e só cria se ausente.
"""

from __future__ import annotations

import asyncio
import random
from typing import Any

import httpx

from esteira.config import NIMBUS_SISTEMAS_URL
from esteira import storage as storage_mod
from esteira.storage import EsteiraStorage

STATUS_TRANSITORIOS = {502, 503, 504}
MAX_TENTATIVAS_PADRAO = 10


class ErroTransitorioSistema(RuntimeError):
    """Erro transitório de comunicação ou indisponibilidade (502/503/504/rede)."""


class ErroPermanenteSistema(RuntimeError):
    """Erro não transitório retornado por um dos sistemas da Nimbus."""


class SistemasClient:
    """Encapsula chamadas idempotentes e auditadas para E-mail, GitHub, Chat e Nuvem."""

    def __init__(
        self,
        base_url: str = NIMBUS_SISTEMAS_URL,
        store: EsteiraStorage | None = None,
        max_tentativas: int = MAX_TENTATIVAS_PADRAO,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._store_override = store
        self.max_tentativas = max_tentativas

    @property
    def _storage(self) -> EsteiraStorage:
        return self._store_override or storage_mod.storage

    async def _executar_com_retry(
        self,
        *,
        pedido_id: str,
        sistema: str,
        operacao: str,
        alvo: str,
        fn_tentativa,
    ) -> Any:
        ultimo_erro: Exception | None = None
        for tentativa in range(1, self.max_tentativas + 1):
            try:
                return await fn_tentativa(tentativa)
            except (ErroTransitorioSistema, httpx.TransportError, httpx.TimeoutException) as erro:
                ultimo_erro = erro
                if tentativa >= self.max_tentativas:
                    break
                atraso = min(2.0, 0.15 * (1.8 ** (tentativa - 1))) + random.uniform(0.0, 0.1)
                self._storage.registrar_trilha(
                    pedido_id,
                    "retentativa_sistema",
                    {
                        "sistema": sistema,
                        "operacao": operacao,
                        "alvo": alvo,
                        "tentativa": tentativa,
                        "erro": str(erro),
                        "proxima_espera_s": round(atraso, 3),
                    },
                )
                await asyncio.sleep(atraso)
        raise ErroTransitorioSistema(
            f"Falha persistente em {sistema}.{operacao} ({alvo}) após {self.max_tentativas} tentativas: {ultimo_erro}"
        )

    def _auditar_chamada(
        self,
        pedido_id: str,
        sistema: str,
        operacao: str,
        alvo: str,
        status: int,
        resultado: str,
        tentativa: int,
    ) -> None:
        self._storage.registrar_trilha(
            pedido_id,
            "chamada_sistema",
            {
                "sistema": sistema,
                "operacao": operacao,
                "alvo": alvo,
                "status": status,
                "resultado": resultado,
                "tentativa": tentativa,
            },
        )

    # ------------------------------------------------------------------
    # E-mail
    # ------------------------------------------------------------------

    async def criar_email(self, pedido_id: str, email: str) -> str:
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str:
                resp = await client.post("/email/contas", json={"email": email})
                if resp.status_code == 201:
                    self._auditar_chamada(pedido_id, "email", "criar_conta", email, 201, "criado", n)
                    return f"email:{email}"
                if resp.status_code == 409:
                    self._auditar_chamada(pedido_id, "email", "criar_conta", email, 409, "ja_existia", n)
                    return f"email:{email}"
                if resp.status_code in STATUS_TRANSITORIOS:
                    self._auditar_chamada(pedido_id, "email", "criar_conta", email, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "email", "criar_conta", email, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} ao criar e-mail {email}: {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="email",
                operacao="criar_conta",
                alvo=email,
                fn_tentativa=tentativa,
            )

    async def remover_email(self, pedido_id: str, email: str) -> str | None:
        teve_falha_504 = False
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str | None:
                nonlocal teve_falha_504
                resp = await client.delete(f"/email/contas/{email}")
                if resp.status_code == 204:
                    self._auditar_chamada(pedido_id, "email", "remover_conta", email, 204, "removido", n)
                    return f"email:{email}"
                if resp.status_code == 404:
                    resultado = "removido_em_tentativa_anterior" if teve_falha_504 else "nao_encontrado"
                    self._auditar_chamada(pedido_id, "email", "remover_conta", email, 404, resultado, n)
                    return f"email:{email}" if teve_falha_504 else None
                if resp.status_code in STATUS_TRANSITORIOS:
                    if resp.status_code == 504:
                        teve_falha_504 = True
                    self._auditar_chamada(pedido_id, "email", "remover_conta", email, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "email", "remover_conta", email, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} ao remover e-mail {email}: {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="email",
                operacao="remover_conta",
                alvo=email,
                fn_tentativa=tentativa,
            )

    # ------------------------------------------------------------------
    # GitHub
    # ------------------------------------------------------------------

    async def adicionar_membro_github(self, pedido_id: str, time: str, email: str) -> str:
        alvo = f"{time}:{email}"
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str:
                resp = await client.put(f"/github/times/{time}/membros/{email}")
                if resp.status_code == 200:
                    corpo = resp.json()
                    res = "ja_existia" if corpo.get("ja_era_membro") else "criado"
                    self._auditar_chamada(pedido_id, "github", "adicionar_membro", alvo, 200, res, n)
                    return f"github:{time}"
                if resp.status_code in STATUS_TRANSITORIOS:
                    self._auditar_chamada(pedido_id, "github", "adicionar_membro", alvo, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "github", "adicionar_membro", alvo, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} no GitHub ({alvo}): {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="github",
                operacao="adicionar_membro",
                alvo=alvo,
                fn_tentativa=tentativa,
            )

    async def remover_membro_github(self, pedido_id: str, time: str, email: str) -> str:
        alvo = f"{time}:{email}"
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str:
                resp = await client.delete(f"/github/times/{time}/membros/{email}")
                if resp.status_code == 204:
                    self._auditar_chamada(pedido_id, "github", "remover_membro", alvo, 204, "removido", n)
                    return f"github:{time}"
                if resp.status_code in STATUS_TRANSITORIOS:
                    self._auditar_chamada(pedido_id, "github", "remover_membro", alvo, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "github", "remover_membro", alvo, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} ao remover GitHub ({alvo}): {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="github",
                operacao="remover_membro",
                alvo=alvo,
                fn_tentativa=tentativa,
            )

    # ------------------------------------------------------------------
    # Chat (Idempotency-Key determinística)
    # ------------------------------------------------------------------

    async def adicionar_membro_chat(self, pedido_id: str, canal: str, email: str) -> str:
        alvo = f"{canal}:{email}"
        chave_idempotencia = f"{pedido_id}:chat:{canal}:{email}"
        headers = {"Idempotency-Key": chave_idempotencia}
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str:
                resp = await client.post(
                    f"/chat/canais/{canal}/membros",
                    json={"email": email},
                    headers=headers,
                )
                if resp.status_code == 201:
                    self._auditar_chamada(pedido_id, "chat", "adicionar_membro", alvo, 201, "criado", n)
                    return f"chat:{canal}"
                if resp.status_code == 200:
                    self._auditar_chamada(pedido_id, "chat", "adicionar_membro", alvo, 200, "ja_existia", n)
                    return f"chat:{canal}"
                if resp.status_code in STATUS_TRANSITORIOS:
                    self._auditar_chamada(pedido_id, "chat", "adicionar_membro", alvo, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "chat", "adicionar_membro", alvo, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} no Chat ({alvo}): {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="chat",
                operacao="adicionar_membro",
                alvo=alvo,
                fn_tentativa=tentativa,
            )

    async def remover_membro_chat(self, pedido_id: str, canal: str, email: str) -> str:
        alvo = f"{canal}:{email}"
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str:
                resp = await client.delete(f"/chat/canais/{canal}/membros/{email}")
                if resp.status_code == 204:
                    self._auditar_chamada(pedido_id, "chat", "remover_membro", alvo, 204, "removido", n)
                    return f"chat:{canal}"
                if resp.status_code in STATUS_TRANSITORIOS:
                    self._auditar_chamada(pedido_id, "chat", "remover_membro", alvo, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "chat", "remover_membro", alvo, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} ao remover Chat ({alvo}): {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="chat",
                operacao="remover_membro",
                alvo=alvo,
                fn_tentativa=tentativa,
            )

    # ------------------------------------------------------------------
    # Nuvem (check-before-create para zero duplicidade em grava_e_falha)
    # ------------------------------------------------------------------

    async def atribuir_papel_nuvem(self, pedido_id: str, email: str, papel: str) -> str:
        alvo = f"{email}:{papel}"
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            async def tentativa(n: int) -> str:
                # Consulta estado atual antes de criar: impede duplicado após grava_e_falha (504).
                resp_lista = await client.get("/nuvem/papeis", params={"email": email})
                if resp_lista.status_code in STATUS_TRANSITORIOS:
                    raise ErroTransitorioSistema(f"HTTP {resp_lista.status_code} ao consultar nuvem")
                resp_lista.raise_for_status()
                atribuicoes = resp_lista.json().get("atribuicoes", [])
                if any(a.get("papel") == papel for a in atribuicoes):
                    self._auditar_chamada(
                        pedido_id,
                        "nuvem",
                        "verificar_papel",
                        alvo,
                        200,
                        "ja_existia",
                        n,
                    )
                    return f"nuvem:{papel}"

                resp = await client.post("/nuvem/papeis", json={"email": email, "papel": papel})
                if resp.status_code == 201:
                    self._auditar_chamada(pedido_id, "nuvem", "atribuir_papel", alvo, 201, "criado", n)
                    return f"nuvem:{papel}"
                if resp.status_code in STATUS_TRANSITORIOS:
                    self._auditar_chamada(pedido_id, "nuvem", "atribuir_papel", alvo, resp.status_code, "erro_transitorio", n)
                    raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                self._auditar_chamada(pedido_id, "nuvem", "atribuir_papel", alvo, resp.status_code, "erro", n)
                raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} na Nuvem ({alvo}): {resp.text}")

            return await self._executar_com_retry(
                pedido_id=pedido_id,
                sistema="nuvem",
                operacao="atribuir_papel",
                alvo=alvo,
                fn_tentativa=tentativa,
            )

    async def revogar_todos_papeis_nuvem(self, pedido_id: str, email: str) -> list[str]:
        revogados: list[str] = []
        async with httpx.AsyncClient(base_url=self.base_url, timeout=30.0) as client:
            resp_lista = await client.get("/nuvem/papeis", params={"email": email})
            resp_lista.raise_for_status()
            atribuicoes = resp_lista.json().get("atribuicoes", [])

            for atribuicao in atribuicoes:
                id_atribuicao = atribuicao["id"]
                papel = atribuicao["papel"]
                alvo = f"{email}:{papel}({id_atribuicao})"

                async def tentativa(n: int, aid: str = id_atribuicao, alv: str = alvo) -> None:
                    resp = await client.delete(f"/nuvem/papeis/{aid}")
                    if resp.status_code == 204:
                        self._auditar_chamada(pedido_id, "nuvem", "remover_atribuicao", alv, 204, "removido", n)
                        return
                    if resp.status_code == 404:
                        self._auditar_chamada(pedido_id, "nuvem", "remover_atribuicao", alv, 404, "nao_encontrado", n)
                        return
                    if resp.status_code in STATUS_TRANSITORIOS:
                        self._auditar_chamada(pedido_id, "nuvem", "remover_atribuicao", alv, resp.status_code, "erro_transitorio", n)
                        raise ErroTransitorioSistema(f"HTTP {resp.status_code}")
                    self._auditar_chamada(pedido_id, "nuvem", "remover_atribuicao", alv, resp.status_code, "erro", n)
                    raise ErroPermanenteSistema(f"Erro HTTP {resp.status_code} ao remover papel ({alv}): {resp.text}")

                await self._executar_com_retry(
                    pedido_id=pedido_id,
                    sistema="nuvem",
                    operacao="remover_atribuicao",
                    alvo=alvo,
                    fn_tentativa=tentativa,
                )
                item = f"nuvem:{papel}"
                if item not in revogados:
                    revogados.append(item)

        return revogados


sistemas_client = SistemasClient()
