"""Política determinística de acessos da Nimbus.

Lê diretamente `dados/politica.json` e calcula os acessos em código,
sem qualquer decisão do modelo e sem importar o pacote `nimbus`.
"""

from __future__ import annotations

import json
import re
import unicodedata
from typing import Any

from esteira.config import CAMINHO_POLITICA


def _normalizar_parte_email(texto: str) -> str:
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    sem_acentos = "".join(c for c in decomposto if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9-]", "", sem_acentos)


def gerar_email(nome_completo: str) -> str:
    """Gera o e-mail corporativo: primeiro nome e último sobrenome, minúsculos e sem acentos."""
    partes = [p for p in nome_completo.strip().split() if p]
    if not partes:
        raise ValueError("Nome completo não pode ser vazio para gerar e-mail.")
    primeiro = _normalizar_parte_email(partes[0])
    ultimo = _normalizar_parte_email(partes[-1]) if len(partes) > 1 else ""
    usuario = f"{primeiro}.{ultimo}" if ultimo else primeiro
    return f"{usuario}@nimbus.dev"


def carregar_politica() -> dict[str, Any]:
    """Carrega o arquivo `dados/politica.json`."""
    with CAMINHO_POLITICA.open("r", encoding="utf-8") as arquivo:
        return json.load(arquivo)


def _deduplicar(itens: list[str]) -> list[str]:
    vistos: set[str] = set()
    resultado: list[str] = []
    for item in itens:
        if item not in vistos:
            vistos.add(item)
            resultado.append(item)
    return resultado


def calcular_plano_acessos(time_id: str, nivel: str) -> dict[str, Any]:
    """Calcula acessos não sensíveis e sensíveis somando todos + por_time + por_nivel."""
    politica = carregar_politica()
    bloco_todos = politica.get("todos", {})
    bloco_time = politica.get("por_time", {}).get(time_id)
    bloco_nivel = politica.get("por_nivel", {}).get(nivel)

    if bloco_time is None:
        raise ValueError(f"Time '{time_id}' não existe na política de acessos.")
    if bloco_nivel is None:
        raise ValueError(f"Nível '{nivel}' não existe na política de acessos.")

    email_obrigatorio = bool(
        bloco_todos.get("email", False)
        or bloco_time.get("email", False)
        or bloco_nivel.get("email", False)
    )

    times_github = _deduplicar(
        list(bloco_todos.get("times_github", []))
        + list(bloco_time.get("times_github", []))
        + list(bloco_nivel.get("times_github", []))
    )
    canais = _deduplicar(
        list(bloco_todos.get("canais", []))
        + list(bloco_time.get("canais", []))
        + list(bloco_nivel.get("canais", []))
    )
    papeis_nuvem = _deduplicar(
        list(bloco_todos.get("papeis_nuvem", []))
        + list(bloco_time.get("papeis_nuvem", []))
        + list(bloco_nivel.get("papeis_nuvem", []))
    )

    regras_sensiveis = politica.get("sensiveis", {})
    github_sensiveis_set = set(regras_sensiveis.get("times_github", []))
    canais_sensiveis_set = set(regras_sensiveis.get("canais", []))
    nuvem_sensiveis_set = set(regras_sensiveis.get("papeis_nuvem", []))

    nao_sensiveis = {
        "email": email_obrigatorio,
        "times_github": [t for t in times_github if t not in github_sensiveis_set],
        "canais": [c for c in canais if c not in canais_sensiveis_set],
        "papeis_nuvem": [p for p in papeis_nuvem if p not in nuvem_sensiveis_set],
    }
    sensiveis = {
        "times_github": [t for t in times_github if t in github_sensiveis_set],
        "canais": [c for c in canais if c in canais_sensiveis_set],
        "papeis_nuvem": [p for p in papeis_nuvem if p in nuvem_sensiveis_set],
    }

    tem_sensiveis = bool(
        sensiveis["times_github"] or sensiveis["canais"] or sensiveis["papeis_nuvem"]
    )

    return {
        "nao_sensiveis": nao_sensiveis,
        "sensiveis": sensiveis,
        "tem_sensiveis": tem_sensiveis,
    }


def listar_recursos_desligamento() -> dict[str, list[str]]:
    """Lista todos os times do GitHub e canais do chat presentes em qualquer bloco da política."""
    politica = carregar_politica()
    times_github: list[str] = []
    canais: list[str] = []

    blocos: list[dict[str, Any]] = [
        politica.get("todos", {}),
        *politica.get("por_time", {}).values(),
        *politica.get("por_nivel", {}).values(),
        politica.get("sensiveis", {}),
    ]
    for bloco in blocos:
        times_github.extend(bloco.get("times_github", []))
        canais.extend(bloco.get("canais", []))

    return {
        "times_github": _deduplicar(times_github),
        "canais": _deduplicar(canais),
    }
