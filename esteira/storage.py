"""Persistência unificada em SQLite para pedidos, pendências e trilha de auditoria."""

from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator

from esteira.config import CAMINHO_DB

_UNSET = object()


def _agora_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


class EsteiraStorage:
    """Armazena pedidos, controle de pendências respondidas e trilha de auditoria em SQLite."""

    def __init__(self, db_path: Path | str = CAMINHO_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._inicializar_esquema()

    @contextmanager
    def _conectar(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _inicializar_esquema(self) -> None:
        with self._lock, self._conectar() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS esteira_pedidos (
                    pedido_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    situacao TEXT NOT NULL,
                    pendencia_json TEXT,
                    pedido_json TEXT,
                    acessos_json TEXT NOT NULL,
                    criado_em TEXT NOT NULL,
                    atualizado_em TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS esteira_pendencias_respondidas (
                    pedido_id TEXT NOT NULL,
                    pendencia_id TEXT NOT NULL,
                    respondida_em TEXT NOT NULL,
                    PRIMARY KEY (pedido_id, pendencia_id)
                );

                CREATE TABLE IF NOT EXISTS esteira_trilha (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pedido_id TEXT NOT NULL,
                    horario TEXT NOT NULL,
                    etapa TEXT NOT NULL,
                    detalhe_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_esteira_trilha_pedido
                    ON esteira_trilha (pedido_id, id);
                """
            )

    def criar_pedido(self, pedido_id: str, session_id: str) -> None:
        agora = _agora_iso()
        acessos_iniciais = json.dumps({"criados": [], "revogados": []}, ensure_ascii=False)
        with self._lock, self._conectar() as conn:
            conn.execute(
                """
                INSERT INTO esteira_pedidos (
                    pedido_id, session_id, situacao, pendencia_json, pedido_json, acessos_json, criado_em, atualizado_em
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (pedido_id, session_id, "aguardando_resposta", None, None, acessos_iniciais, agora, agora),
            )

    def obter_pedido(self, pedido_id: str) -> dict[str, Any] | None:
        with self._lock, self._conectar() as conn:
            row = conn.execute(
                "SELECT * FROM esteira_pedidos WHERE pedido_id = ?",
                (pedido_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "pedido_id": row["pedido_id"],
            "session_id": row["session_id"],
            "situacao": row["situacao"],
            "pendencia": json.loads(row["pendencia_json"]) if row["pendencia_json"] else None,
            "pedido": json.loads(row["pedido_json"]) if row["pedido_json"] else None,
            "acessos": json.loads(row["acessos_json"]),
        }

    def atualizar_pedido(
        self,
        pedido_id: str,
        *,
        situacao: str | None = None,
        pendencia: Any = _UNSET,
        pedido: Any = _UNSET,
        acessos: Any = _UNSET,
    ) -> None:
        campos: list[str] = ["atualizado_em = ?"]
        valores: list[Any] = [_agora_iso()]

        if situacao is not None:
            campos.append("situacao = ?")
            valores.append(situacao)
        if pendencia is not _UNSET:
            campos.append("pendencia_json = ?")
            valores.append(json.dumps(pendencia, ensure_ascii=False) if pendencia is not None else None)
        if pedido is not _UNSET:
            campos.append("pedido_json = ?")
            valores.append(json.dumps(pedido, ensure_ascii=False) if pedido is not None else None)
        if acessos is not _UNSET:
            campos.append("acessos_json = ?")
            valores.append(json.dumps(acessos, ensure_ascii=False))

        valores.append(pedido_id)
        sql = f"UPDATE esteira_pedidos SET {', '.join(campos)} WHERE pedido_id = ?"
        with self._lock, self._conectar() as conn:
            conn.execute(sql, valores)

    def registrar_acesso(self, pedido_id: str, chave: str, item: str) -> None:
        """Registra um acesso em `criados` ou `revogados` de forma atômica e sem duplicatas."""
        if chave not in ("criados", "revogados"):
            raise ValueError(f"Chave de acesso inválida: {chave}")
        with self._lock, self._conectar() as conn:
            row = conn.execute(
                "SELECT acessos_json FROM esteira_pedidos WHERE pedido_id = ?",
                (pedido_id,),
            ).fetchone()
            if row is None:
                return
            acessos = json.loads(row["acessos_json"])
            lista = acessos.setdefault(chave, [])
            if item not in lista:
                lista.append(item)
                conn.execute(
                    "UPDATE esteira_pedidos SET acessos_json = ?, atualizado_em = ? WHERE pedido_id = ?",
                    (json.dumps(acessos, ensure_ascii=False), _agora_iso(), pedido_id),
                )

    def marcar_pendencia_respondida(self, pedido_id: str, pendencia_id: str) -> bool:
        with self._lock, self._conectar() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO esteira_pendencias_respondidas (pedido_id, pendencia_id, respondida_em)
                    VALUES (?, ?, ?)
                    """,
                    (pedido_id, pendencia_id, _agora_iso()),
                )
                return True
            except sqlite3.IntegrityError:
                return False

    def pendencia_ja_respondida(self, pedido_id: str, pendencia_id: str) -> bool:
        with self._lock, self._conectar() as conn:
            row = conn.execute(
                """
                SELECT 1 FROM esteira_pendencias_respondidas
                WHERE pedido_id = ? AND pendencia_id = ?
                """,
                (pedido_id, pendencia_id),
            ).fetchone()
        return row is not None

    def registrar_trilha(self, pedido_id: str, etapa: str, detalhe: Any) -> None:
        if not pedido_id:
            return
        with self._lock, self._conectar() as conn:
            conn.execute(
                """
                INSERT INTO esteira_trilha (pedido_id, horario, etapa, detalhe_json)
                VALUES (?, ?, ?, ?)
                """,
                (pedido_id, _agora_iso(), etapa, json.dumps(detalhe, ensure_ascii=False)),
            )

    def obter_trilha(self, pedido_id: str) -> list[dict[str, Any]]:
        with self._lock, self._conectar() as conn:
            rows = conn.execute(
                """
                SELECT horario, etapa, detalhe_json
                FROM esteira_trilha
                WHERE pedido_id = ?
                ORDER BY id ASC
                """,
                (pedido_id,),
            ).fetchall()
        return [
            {
                "horario": row["horario"],
                "etapa": row["etapa"],
                "detalhe": json.loads(row["detalhe_json"]),
            }
            for row in rows
        ]


storage = EsteiraStorage()
