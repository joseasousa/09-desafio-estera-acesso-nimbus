"""Agente extrator de pedidos do RH com Google ADK, output_schema e servidor MCP."""

from __future__ import annotations

from typing import Literal

from google.adk import Agent
from google.adk.tools.mcp_tool import McpToolset, StreamableHTTPConnectionParams
from pydantic import BaseModel, Field

from esteira.config import GEMINI_MODEL, NIMBUS_DIRETORIO_MCP_URL


class PedidoExtraido(BaseModel):
    """Estrutura canônica extraída do texto livre enviado pelo RH."""

    tipo: Literal["admissao", "desligamento"] | None = Field(
        default=None,
        description="Tipo do pedido: 'admissao' ou 'desligamento'. Null se não estiver claro.",
    )
    pessoa: str | None = Field(
        default=None,
        description="Nome completo da pessoa (ou e-mail, se informado). Null se ausente.",
    )
    time: str | None = Field(
        default=None,
        description=(
            "ID canônico do time no diretório (ex: pagamentos, risco, plataforma, dados). "
            "Se o RH citou um time que não existe no diretório, devolva exatamente o nome citado pelo RH. "
            "Se o RH não citou nenhum time, devolva null (nunca invente)."
        ),
    )
    cargo: str | None = Field(
        default=None,
        description=(
            "ID canônico do cargo no diretório (ex: engenheiro-de-software, engenheiro-de-dados, analista-de-produto). "
            "Se o RH citou um cargo inexistente, devolva o texto citado. Se não citou, devolva null."
        ),
    )
    nivel: str | None = Field(
        default=None,
        description=(
            "Nível canônico no diretório ('junior', 'pleno' ou 'senior'). "
            "Normalize gênero e acentos (ex: plena -> pleno, júnior -> junior, sênior -> senior). "
            "Se não foi citado, devolva null."
        ),
    )


INSTRUCAO_EXTRATOR = """Você é o agente responsável por interpretar pedidos do RH da empresa Nimbus escritos em português.

Regras obrigatórias:
1. Extraia apenas: tipo ('admissao' ou 'desligamento'), pessoa, time, cargo e nivel.
2. Consulte o diretório da Nimbus usando as ferramentas MCP disponíveis:
   - Em admissões, consulte `listar_times` (ou `consultar_time`) e `listar_cargos` para mapear o que o RH escreveu aos IDs oficiais do diretório (por exemplo, "engenheira de software" -> "engenheiro-de-software", "time de Risco" -> "risco", "plena" -> "pleno").
   - Em desligamentos, consulte `consultar_colaborador` para confirmar o colaborador no diretório.
3. NUNCA invente, adivinhe ou complete campos que o RH não informou. Se o time, cargo, nível ou pessoa não foi informado, devolva null nesse campo.
4. Se o RH informou um time, cargo ou nível que NÃO existe no diretório (por exemplo, "Jurídico"), NÃO substitua por outro valor válido: devolva exatamente o valor informado pelo RH para que a etapa de validação pergunte ao RH.
5. Se houver histórico de perguntas e respostas do RH na mensagem, combine todas as informações mantendo os dados válidos já informados e aplicando a correção mais recente do RH.
6. Você NÃO decide nem escolhe acessos (e-mail, GitHub, chat, nuvem). Apenas extraia os dados estruturados do pedido.
"""


def criar_agente_extrator() -> Agent:
    """Cria o LlmAgent extrator conectado ao servidor MCP do diretório da Nimbus."""
    toolset_diretorio = McpToolset(
        connection_params=StreamableHTTPConnectionParams(
            url=NIMBUS_DIRETORIO_MCP_URL,
            timeout=15.0,
        )
    )
    return Agent(
        name="extrator_pedido",
        model=GEMINI_MODEL,
        description="Interpreta pedidos de admissão e desligamento do RH consultando o diretório via MCP.",
        instruction=INSTRUCAO_EXTRATOR,
        tools=[toolset_diretorio],
        output_schema=PedidoExtraido,
        output_key="pedido_bruto",
    )
