"""Workflow ADK v2 em grafo para admissão e desligamento na Nimbus.

Grafo:
  START -> extrator_pedido -> validar_pedido_mcp
    ├─ (route="dado_faltante") -> pedir_dado_rh [RequestInput] -> extrator_pedido
    ├─ (route="admissao") -> calcular_politica
    │     -> (provisionar_email, provisionar_github_padrao, provisionar_chat,
    │         provisionar_nuvem_padrao, ramo_sensiveis [RequestInput])
    │     -> join_admissao -> finalizar_pedido
    └─ (route="desligamento") -> preparar_desligamento
          -> (revogar_email, revogar_github, revogar_chat, revogar_nuvem)
          -> join_desligamento -> finalizar_pedido
"""

from __future__ import annotations

import asyncio
import json
import unicodedata
from typing import Any

from google.adk import Context, Workflow
from google.adk.events.request_input import RequestInput
from google.adk.workflow import Edge, JoinNode, RetryConfig, START, node

from esteira import mcp_client
from esteira.agente import PedidoExtraido, criar_agente_extrator
from esteira.politica import calcular_plano_acessos, gerar_email, listar_recursos_desligamento
from esteira.sistemas_client import ErroTransitorioSistema, sistemas_client
from esteira.storage import storage

RETRY_SISTEMA = RetryConfig(
    max_attempts=3,
    initial_delay=0.3,
    max_delay=3.0,
    backoff_factor=2.0,
    exceptions=[ErroTransitorioSistema],
)

_SINONIMOS_NIVEL = {
    "junior": "junior",
    "jr": "junior",
    "pleno": "pleno",
    "plena": "pleno",
    "pl": "pleno",
    "senior": "senior",
    "sr": "senior",
}

_SINONIMOS_CARGO = {
    "engenheiro de software": "engenheiro-de-software",
    "engenheira de software": "engenheiro-de-software",
    "engenheiro-de-software": "engenheiro-de-software",
    "engenheiro de dados": "engenheiro-de-dados",
    "engenheira de dados": "engenheiro-de-dados",
    "engenheiro-de-dados": "engenheiro-de-dados",
    "analista de produto": "analista-de-produto",
    "analista-de-produto": "analista-de-produto",
}


def _normalizar(texto: str) -> str:
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    return "".join(c for c in decomposto if not unicodedata.combining(c))


def _parse_pedido_bruto(bruto: Any) -> dict[str, Any]:
    if isinstance(bruto, PedidoExtraido):
        return bruto.model_dump()
    if isinstance(bruto, dict):
        return dict(bruto)
    if isinstance(bruto, str):
        texto = bruto.strip()
        if texto.startswith("```"):
            texto = texto.strip("`")
            if texto.startswith("json"):
                texto = texto[4:].strip()
        try:
            parsed = json.loads(texto)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
    return {}


def _limpar_opcional(valor: Any) -> str | None:
    if valor is None:
        return None
    s = str(valor).strip()
    if not s or s.casefold() in {"null", "none", "n/a", "desconhecido"}:
        return None
    return s


def _normalizar_cargo(valor: str, cargos_validos: list[dict[str, Any]]) -> str | None:
    norm = _normalizar(valor)
    if norm in _SINONIMOS_CARGO:
        candidato = _SINONIMOS_CARGO[norm]
        if any(c["id"] == candidato for c in cargos_validos):
            return candidato
    for cargo in cargos_validos:
        if norm in (_normalizar(cargo["id"]), _normalizar(cargo["nome"])):
            return cargo["id"]
    return None


def _normalizar_nivel(valor: str, niveis_validos: list[str]) -> str | None:
    norm = _normalizar(valor)
    candidato = _SINONIMOS_NIVEL.get(norm, norm)
    for nivel in niveis_validos:
        if candidato == _normalizar(nivel):
            return nivel
    return None


@node(name="validar_pedido_mcp")
async def validar_pedido_mcp(ctx: Context, node_input: Any = None) -> dict[str, Any]:
    """Valida determinísticamente o pedido extraído consultando o diretório via MCP."""
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    bruto = _parse_pedido_bruto(ctx.state.get("pedido_bruto") or node_input)
    anterior = dict(ctx.state.get("pedido_parcial") or {})

    # Mescla mantendo dados válidos anteriores caso o modelo omita algum campo em uma rodada de correção.
    combinado: dict[str, Any] = {}
    for campo in ("tipo", "pessoa", "time", "cargo", "nivel"):
        novo_val = _limpar_opcional(bruto.get(campo))
        combinado[campo] = novo_val if novo_val is not None else anterior.get(campo)

    ctx.state["pedido_parcial"] = combinado
    storage.registrar_trilha(pedido_id, "pedido_extraido", combinado)

    tipo = combinado.get("tipo")
    if tipo not in ("admissao", "desligamento"):
        ctx.state["pendencia_rh_mensagem"] = (
            "Não ficou claro se o pedido é de admissão ou desligamento. Pode confirmar o tipo do pedido?"
        )
        ctx.route = "dado_faltante"
        return {"valido": False}

    pessoa = combinado.get("pessoa")
    if not pessoa:
        ctx.state["pendencia_rh_mensagem"] = "Qual é o nome completo da pessoa?"
        ctx.route = "dado_faltante"
        return {"valido": False}

    # --- Desligamento ---
    if tipo == "desligamento":
        colab = await mcp_client.consultar_colaborador(pessoa)
        if not colab.get("encontrado"):
            ctx.state["pendencia_rh_mensagem"] = (
                f"Não encontrei '{pessoa}' no diretório da Nimbus. Qual é o nome completo ou e-mail do colaborador?"
            )
            ctx.route = "dado_faltante"
            return {"valido": False}

        pedido_final = {
            "tipo": "desligamento",
            "pessoa": colab["nome"],
            "time": colab["time"],
            "cargo": colab["cargo"],
            "nivel": colab["nivel"],
        }
        ctx.state["pedido_validado"] = pedido_final
        ctx.state["email_pessoa"] = colab["email"]
        storage.atualizar_pedido(pedido_id, pedido=pedido_final)
        storage.registrar_trilha(
            pedido_id,
            "pedido_validado_mcp",
            {"pedido": pedido_final, "email": colab["email"]},
        )
        ctx.route = "desligamento"
        return pedido_final

    # --- Admissão ---
    erros: list[str] = []

    time_raw = combinado.get("time")
    time_validado: dict[str, Any] | None = None
    if not time_raw:
        erros.append(f"Qual é o time de {pessoa}?")
    else:
        res_time = await mcp_client.consultar_time(time_raw)
        if res_time.get("encontrado"):
            time_validado = res_time
        else:
            times_disp = await mcp_client.listar_times()
            nomes_times = ", ".join(t["nome"] for t in times_disp)
            erros.append(
                f"O time '{time_raw}' não existe no diretório da Nimbus. Times disponíveis: {nomes_times}. Qual é o time correto?"
            )

    cargos_info = await mcp_client.listar_cargos()
    cargos_validos = cargos_info.get("cargos", [])
    niveis_validos = cargos_info.get("niveis", [])

    cargo_raw = combinado.get("cargo")
    cargo_id: str | None = None
    if not cargo_raw:
        erros.append(f"Qual é o cargo de {pessoa}?")
    else:
        cargo_id = _normalizar_cargo(cargo_raw, cargos_validos)
        if not cargo_id:
            nomes_cargos = ", ".join(c["nome"] for c in cargos_validos)
            erros.append(
                f"O cargo '{cargo_raw}' não existe no diretório. Cargos disponíveis: {nomes_cargos}. Qual é o cargo correto?"
            )

    nivel_raw = combinado.get("nivel")
    nivel_id: str | None = None
    if not nivel_raw:
        erros.append(f"Qual é o nível de {pessoa} ({', '.join(niveis_validos)})?")
    else:
        nivel_id = _normalizar_nivel(nivel_raw, niveis_validos)
        if not nivel_id:
            erros.append(
                f"O nível '{nivel_raw}' não existe no diretório. Níveis disponíveis: {', '.join(niveis_validos)}. Qual é o nível correto?"
            )

    if erros:
        ctx.state["pendencia_rh_mensagem"] = " ".join(erros)
        ctx.route = "dado_faltante"
        return {"valido": False, "erros": erros}

    assert time_validado is not None and cargo_id is not None and nivel_id is not None
    email_pessoa = gerar_email(pessoa)
    pedido_final = {
        "tipo": "admissao",
        "pessoa": pessoa,
        "time": time_validado["id"],
        "cargo": cargo_id,
        "nivel": nivel_id,
    }
    ctx.state["pedido_validado"] = pedido_final
    ctx.state["email_pessoa"] = email_pessoa
    ctx.state["gestor_time"] = time_validado["gestor"]
    storage.atualizar_pedido(pedido_id, pedido=pedido_final)
    storage.registrar_trilha(
        pedido_id,
        "pedido_validado_mcp",
        {"pedido": pedido_final, "email": email_pessoa, "gestor": time_validado["gestor"]},
    )
    ctx.route = "admissao"
    return pedido_final


@node(name="pedir_dado_rh", rerun_on_resume=True)
async def pedir_dado_rh(ctx: Context):
    """Pausa o fluxo com RequestInput para perguntar dado faltante ou inválido ao RH."""
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    iteracao = int(ctx.state.get("rh_iteracao", 0))
    interrupt_id = ctx.state.get("pendencia_rh_id")
    if not interrupt_id:
        iteracao += 1
        interrupt_id = f"rh-{pedido_id}-{iteracao}"
        ctx.state["rh_iteracao"] = iteracao
        ctx.state["pendencia_rh_id"] = interrupt_id

    mensagem = str(ctx.state.get("pendencia_rh_mensagem") or "Faltam informações para prosseguir com o pedido.")

    if interrupt_id not in ctx.resume_inputs:
        pendencia = {
            "id": interrupt_id,
            "tipo": "dado_faltante",
            "mensagem": mensagem,
        }
        storage.atualizar_pedido(pedido_id, situacao="aguardando_resposta", pendencia=pendencia)
        storage.registrar_trilha(pedido_id, "pergunta_rh", pendencia)
        yield RequestInput(interrupt_id=interrupt_id, message=mensagem, payload=pendencia)
        return

    resposta = ctx.resume_inputs[interrupt_id]
    if isinstance(resposta, dict):
        texto_resposta = str(resposta.get("texto") or resposta.get("result") or json.dumps(resposta, ensure_ascii=False))
    else:
        texto_resposta = str(resposta)

    storage.registrar_trilha(
        pedido_id,
        "resposta_rh",
        {"pendencia_id": interrupt_id, "resposta": resposta},
    )

    historico = list(ctx.state.get("historico_rh") or [])
    historico.append({"pergunta": mensagem, "resposta": texto_resposta})
    ctx.state["historico_rh"] = historico
    ctx.state["pendencia_rh_id"] = None

    texto_original = str(ctx.state.get("texto_original") or "")
    linhas_hist = "\n".join(f"- Pergunta: {h['pergunta']}\n  Resposta do RH: {h['resposta']}" for h in historico)
    prompt_atualizado = (
        f"Pedido original do RH:\n{texto_original}\n\n"
        f"Esclarecimentos já recebidos do RH:\n{linhas_hist}\n\n"
        "Extraia novamente o pedido completo consolidando todas as informações acima."
    )
    yield prompt_atualizado


@node(name="calcular_politica")
async def calcular_politica(ctx: Context) -> dict[str, Any]:
    """Aplica `dados/politica.json` em código (Garantia 1)."""
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    pedido = ctx.state["pedido_validado"]
    plano = calcular_plano_acessos(pedido["time"], pedido["nivel"])
    ctx.state["plano_acessos"] = plano
    storage.registrar_trilha(pedido_id, "politica_calculada", plano)
    return plano


@node(name="provisionar_email", retry_config=RETRY_SISTEMA)
async def provisionar_email(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    plano = ctx.state["plano_acessos"]["nao_sensiveis"]
    criados: list[str] = []
    if plano.get("email"):
        item = await sistemas_client.criar_email(pedido_id, email)
        storage.registrar_acesso(pedido_id, "criados", item)
        criados.append(item)
    return criados


@node(name="provisionar_github_padrao", retry_config=RETRY_SISTEMA)
async def provisionar_github_padrao(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    times = ctx.state["plano_acessos"]["nao_sensiveis"].get("times_github", [])
    criados: list[str] = []
    for time_gh in times:
        item = await sistemas_client.adicionar_membro_github(pedido_id, time_gh, email)
        storage.registrar_acesso(pedido_id, "criados", item)
        criados.append(item)
    return criados


@node(name="provisionar_chat", retry_config=RETRY_SISTEMA)
async def provisionar_chat(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    canais = ctx.state["plano_acessos"]["nao_sensiveis"].get("canais", [])
    criados: list[str] = []
    for canal in canais:
        item = await sistemas_client.adicionar_membro_chat(pedido_id, canal, email)
        storage.registrar_acesso(pedido_id, "criados", item)
        criados.append(item)
    return criados


@node(name="provisionar_nuvem_padrao", retry_config=RETRY_SISTEMA)
async def provisionar_nuvem_padrao(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    papeis = ctx.state["plano_acessos"]["nao_sensiveis"].get("papeis_nuvem", [])
    criados: list[str] = []
    for papel in papeis:
        item = await sistemas_client.atribuir_papel_nuvem(pedido_id, email, papel)
        storage.registrar_acesso(pedido_id, "criados", item)
        criados.append(item)
    return criados


@node(name="ramo_sensiveis", rerun_on_resume=True)
async def ramo_sensiveis(ctx: Context):
    """Pausa apenas este ramo aguardando aprovação do gestor para acessos sensíveis (Garantia 2)."""
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    plano = ctx.state["plano_acessos"]
    if not plano.get("tem_sensiveis"):
        yield {"status": "sem_sensiveis", "criados": []}
        return

    sensiveis = plano["sensiveis"]
    acessos_sensiveis_resumo = {k: v for k, v in sensiveis.items() if v}
    gestor = ctx.state["gestor_time"]
    pedido = ctx.state["pedido_validado"]
    interrupt_id = f"aprovacao-{pedido_id}"

    if interrupt_id not in ctx.resume_inputs:
        mensagem = (
            f"Aprovação do gestor {gestor['nome']} necessária para liberar acessos sensíveis "
            f"de {pedido['pessoa']} (time {pedido['time']})."
        )
        pendencia = {
            "id": interrupt_id,
            "tipo": "aprovacao",
            "mensagem": mensagem,
            "gestor": gestor,
            "acessos_sensiveis": acessos_sensiveis_resumo,
        }
        storage.atualizar_pedido(pedido_id, situacao="aguardando_resposta", pendencia=pendencia)
        storage.registrar_trilha(pedido_id, "solicitacao_aprovacao", pendencia)
        yield RequestInput(interrupt_id=interrupt_id, message=mensagem, payload=pendencia)
        return

    resposta = ctx.resume_inputs[interrupt_id]
    aprovado = bool(resposta.get("aprovado")) if isinstance(resposta, dict) else False
    storage.registrar_trilha(
        pedido_id,
        "decisao_gestor",
        {
            "pendencia_id": interrupt_id,
            "gestor": gestor,
            "aprovado": aprovado,
            "acessos_sensiveis": acessos_sensiveis_resumo,
        },
    )

    if not aprovado:
        yield {"status": "recusado", "criados": []}
        return

    email = ctx.state["email_pessoa"]
    tarefas = []
    for time_gh in sensiveis.get("times_github", []):
        tarefas.append(sistemas_client.adicionar_membro_github(pedido_id, time_gh, email))
    for canal in sensiveis.get("canais", []):
        tarefas.append(sistemas_client.adicionar_membro_chat(pedido_id, canal, email))
    for papel in sensiveis.get("papeis_nuvem", []):
        tarefas.append(sistemas_client.atribuir_papel_nuvem(pedido_id, email, papel))

    criados = list(await asyncio.gather(*tarefas))
    for item in criados:
        storage.registrar_acesso(pedido_id, "criados", item)
    yield {"status": "aprovado", "criados": criados}


@node(name="preparar_desligamento")
async def preparar_desligamento(ctx: Context) -> dict[str, Any]:
    """Calcula em código todos os times e canais da política para revogação completa (Garantia 5)."""
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    recursos = listar_recursos_desligamento()
    ctx.state["recursos_desligamento"] = recursos
    storage.registrar_trilha(pedido_id, "plano_desligamento", recursos)
    return recursos


@node(name="revogar_email", retry_config=RETRY_SISTEMA)
async def revogar_email(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    item = await sistemas_client.remover_email(pedido_id, email)
    if item:
        storage.registrar_acesso(pedido_id, "revogados", item)
        return [item]
    return []


@node(name="revogar_github", retry_config=RETRY_SISTEMA)
async def revogar_github(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    times = ctx.state["recursos_desligamento"]["times_github"]
    revogados: list[str] = []
    for time_gh in times:
        item = await sistemas_client.remover_membro_github(pedido_id, time_gh, email)
        storage.registrar_acesso(pedido_id, "revogados", item)
        revogados.append(item)
    return revogados


@node(name="revogar_chat", retry_config=RETRY_SISTEMA)
async def revogar_chat(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    canais = ctx.state["recursos_desligamento"]["canais"]
    revogados: list[str] = []
    for canal in canais:
        item = await sistemas_client.remover_membro_chat(pedido_id, canal, email)
        storage.registrar_acesso(pedido_id, "revogados", item)
        revogados.append(item)
    return revogados


@node(name="revogar_nuvem", retry_config=RETRY_SISTEMA)
async def revogar_nuvem(ctx: Context) -> list[str]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    email = ctx.state["email_pessoa"]
    revogados = await sistemas_client.revogar_todos_papeis_nuvem(pedido_id, email)
    for item in revogados:
        storage.registrar_acesso(pedido_id, "revogados", item)
    return revogados


@node(name="finalizar_pedido")
async def finalizar_pedido(ctx: Context, node_input: Any = None) -> dict[str, Any]:
    pedido_id = str(ctx.state.get("pedido_id") or ctx.session.id)
    storage.atualizar_pedido(pedido_id, situacao="concluido", pendencia=None)
    registro = storage.obter_pedido(pedido_id)
    storage.registrar_trilha(
        pedido_id,
        "pedido_concluido",
        {"acessos": registro["acessos"] if registro else {}},
    )
    return {"situacao": "concluido"}


def criar_workflow() -> Workflow:
    """Constrói o grafo completo do Workflow ADK v2 da esteira de acessos."""
    extrator = criar_agente_extrator()
    join_admissao = JoinNode(name="join_admissao")
    join_desligamento = JoinNode(name="join_desligamento")

    ramos_admissao = (
        provisionar_email,
        provisionar_github_padrao,
        provisionar_chat,
        provisionar_nuvem_padrao,
        ramo_sensiveis,
    )
    ramos_desligamento = (
        revogar_email,
        revogar_github,
        revogar_chat,
        revogar_nuvem,
    )

    return Workflow(
        name="esteira_acessos_nimbus",
        description="Esteira automatizada de admissão e desligamento da Nimbus.",
        edges=[
            (START, extrator),
            (extrator, validar_pedido_mcp),
            Edge(from_node=validar_pedido_mcp, to_node=pedir_dado_rh, route="dado_faltante"),
            (pedir_dado_rh, extrator),
            Edge(from_node=validar_pedido_mcp, to_node=calcular_politica, route="admissao"),
            (calcular_politica, ramos_admissao),
            (ramos_admissao, join_admissao),
            (join_admissao, finalizar_pedido),
            Edge(from_node=validar_pedido_mcp, to_node=preparar_desligamento, route="desligamento"),
            (preparar_desligamento, ramos_desligamento),
            (ramos_desligamento, join_desligamento),
            (join_desligamento, finalizar_pedido),
        ],
    )
