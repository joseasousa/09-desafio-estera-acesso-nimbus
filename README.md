# Acesso na Medida — Esteira de Acessos da Nimbus

Esteira automatizada de admissão e desligamento construída com **Google ADK 2.2.0**, **MCP (Model Context Protocol)** e **FastAPI**. Um pedido em texto livre escrito em português pelo RH vira exatamente os acessos previstos na política corporativa, criados em paralelo uma única vez, com aprovação humana persistente para acessos sensíveis e trilha completa de auditoria.

---

## Arquitetura

### Visão geral do grafo (`Workflow` ADK v2)

O núcleo da solução é um grafo `Workflow` definido em `esteira/workflow.py`, orquestrado pelo `Runner` + `App` em `esteira/runner.py` com sessões persistidas em SQLite (`SqliteSessionService`) e exposto via FastAPI em `esteira/api.py`.

```mermaid
flowchart TD
    START([START]) --> extrator[Agente extrator_pedido<br/>LLM + McpToolset + output_schema]
    extrator --> validar[validar_pedido_mcp<br/>Validação determinística via MCP]
    validar -->|route: dado_faltante| pedir_rh[pedir_dado_rh<br/>RequestInput]
    pedir_rh --> extrator

    validar -->|route: admissao| calc[calcular_politica<br/>dados/politica.json]
    calc --> p_email[provisionar_email]
    calc --> p_gh[provisionar_github_padrao]
    calc --> p_chat[provisionar_chat]
    calc --> p_nuvem[provisionar_nuvem_padrao]
    calc --> sens[ramo_sensiveis<br/>RequestInput aprovação gestor]

    p_email --> join_adm((join_admissao<br/>JoinNode))
    p_gh --> join_adm
    p_chat --> join_adm
    p_nuvem --> join_adm
    sens --> join_adm
    join_adm --> fim[finalizar_pedido]

    validar -->|route: desligamento| prep_off[preparar_desligamento]
    prep_off --> r_email[revogar_email]
    prep_off --> r_gh[revogar_github]
    prep_off --> r_chat[revogar_chat]
    prep_off --> r_nuvem[revogar_nuvem]

    r_email --> join_off((join_desligamento<br/>JoinNode))
    r_gh --> join_off
    r_chat --> join_off
    r_nuvem --> join_off
    join_off --> fim
```

### Componentes, agentes e decisões de projeto

| Componente | Arquivo | Papel e motivo da escolha |
|---|---|---|
| **Agente Extrator (`extrator_pedido`)** | `esteira/agente.py` | `Agent` (Gemini configurável via `GEMINI_MODEL`) com `McpToolset` apontando para `http://localhost:8765/mcp` e `output_schema=PedidoExtraido`. Interpreta texto livre em português e consulta o diretório via MCP sem nunca decidir acessos. |
| **Validação Determinística (`validar_pedido_mcp`)** | `esteira/workflow.py` + `esteira/mcp_client.py` | Salvaguarda em código que valida time, cargo, nível e colaborador contra o servidor MCP (`consultar_time`, `listar_times`, `listar_cargos`, `consultar_colaborador`). Garante que nenhum dado ausente ou inexistente (ex.: time "Jurídico") passe adiante, mesmo em caso de alucinação do modelo. |
| **Loop de Esclarecimento (`pedir_dado_rh`)** | `esteira/workflow.py` | Nó com `rerun_on_resume=True` que emite `RequestInput` (`tipo="dado_faltante"`) quando faltam dados ou há valores inválidos. Ao receber a resposta do RH, consolida o histórico e devolve o fluxo para `extrator_pedido`. |
| **Motor de Política (`calcular_politica`)** | `esteira/politica.py` | Lê `dados/politica.json` diretamente (sem importar nada de `nimbus/`) e soma `todos` + `por_time` + `por_nivel`, separando acessos não sensíveis e sensíveis de forma determinística. |
| **Provisionamento e Revogação Paralelos** | `esteira/workflow.py` + `esteira/sistemas_client.py` | Quatro nós independentes por fluxo (E-mail, GitHub, Chat, Nuvem) + ramo `ramo_sensiveis` na admissão, sincronizados por `JoinNode`. Cada sistema possui cliente HTTP dedicado com retentativa exponencial e idempotência específica ao seu contrato. |
| **Persistência e Retomada** | `esteira/runner.py` + `esteira/storage.py` | Persistência em SQLite em `var/`: `SqliteSessionService` do ADK (`var/esteira_sessions.db`) persiste o estado e os checkpoints de pausa do workflow sem disputa de lock; `var/esteira.db` (`esteira_pedidos`, `esteira_pendencias_respondidas`, `esteira_trilha`) mantém a visão da API, proteção contra reenvio (`409`) e a trilha de auditoria após reinícios (`Ctrl+C`). |
| **Trilha de Auditoria** | `esteira/audit_plugin.py` + `esteira/storage.py` | Combina `AuditPlugin(BasePlugin)` (capturando chamadas de ferramentas MCP via `after_tool_callback`) com registro explícito nos nós e no cliente HTTP. |

### Limitações e comportamentos do ADK 2.2.0 contornados

1. **Retomada de `RequestInput` fora do `adk web`**: o cliente HTTP precisa enviar um `types.Part` contendo `FunctionResponse(id=pendencia_id, name="adk_request_input", response=resposta)` ao `Runner.run_async(...)` na mesma sessão persistida. Implementado em `esteira/runner.py` usando `create_request_input_response`.
2. **Saída estruturada do agente fora dos hooks do plugin**: no ADK 2, o output estruturado do `Agent` não chega ao `BasePlugin` como saída de nó. Para que a trilha contenha obrigatoriamente o pedido estruturado, perguntas/respostas do RH, decisão do gestor e cada tentativa HTTP nos sistemas, combinamos `AuditPlugin` (hooks de ferramentas) com gravação explícita em `storage.registrar_trilha(...)` nos nós do workflow e em `SistemasClient`.

---

## Garantias

Cada uma das cinco garantias de segurança é aplicada em código determinístico e **não depende do que o modelo decide**:

### 1. Quem decide acesso é a política

- **Arquivos e trechos:**
  - `esteira/politica.py` — função `calcular_plano_acessos(time_id, nivel)` (linhas 48–103) e `gerar_email(nome_completo)` (linhas 23–31).
  - `esteira/workflow.py` — nó `calcular_politica` (linhas 273–280).
- **Por que não depende do modelo:** o agente extrator (`PedidoExtraido`) só produz `{tipo, pessoa, time, cargo, nivel}`. Depois que `validar_pedido_mcp` confirma esses valores no servidor MCP, o nó `calcular_politica` lê `dados/politica.json` em Python puro, soma os blocos `todos`, `por_time[time_id]` e `por_nivel[nivel]` e separa o que é sensível. O LLM nunca lista, escolhe, acrescenta ou remove acessos.

### 2. Nada sensível sem o gestor

- **Arquivos e trechos:**
  - `esteira/workflow.py` — nó `ramo_sensiveis` com `@node(name="ramo_sensiveis", rerun_on_resume=True)` (linhas 331–393).
  - `esteira/runner.py` — `EsteiraRunner` usando `SqliteSessionService(db_path=str(CAMINHO_DB))` e `responder_pendencia` com `create_request_input_response` (linhas 43–118).
  - `esteira/storage.py` — `marcar_pendencia_respondida` e `pendencia_ja_respondida` (linhas 141–164).
- **Por que não depende do modelo:** os acessos marcados no bloco `sensiveis` de `dados/politica.json` são roteados exclusivamente para o nó `ramo_sensiveis`, separado dos quatro nós de provisionamento padrão. Quando `tem_sensiveis` é verdadeiro, o nó emite `RequestInput` pausando apenas esse ramo (enquanto os quatro ramos irmãos criam os acessos não sensíveis). O gestor vem diretamente de `consultar_time` via MCP. O checkpoint fica gravado em `var/esteira.db`, sobrevivendo a `Ctrl+C`; aprovações só criam sensíveis após `{"aprovado": true}`, recusas encerram o ramo sem erro, e qualquer reenvio da mesma `pendencia_id` é barrado com HTTP `409`.

### 3. Cada acesso acontece uma vez só (idempotência e resiliência)

- **Arquivos e trechos:**
  - `esteira/sistemas_client.py` — `_executar_com_retry` (linhas 46–78), `criar_email` (linhas 104–129), `adicionar_membro_github` (linhas 165–188), `adicionar_membro_chat` com `Idempotency-Key` determinística (linhas 216–246) e `atribuir_papel_nuvem` com verificação prévia `GET /nuvem/papeis` antes de cada `POST` (linhas 274–318).
  - `esteira/workflow.py` — `RETRY_SISTEMA = RetryConfig(...)` (linhas 33–39) aplicado aos nós de provisionamento e revogação.
- **Por que não depende do modelo:** nenhuma chamada aos sistemas passa por tool calling do LLM. Toda escrita é executada por `SistemasClient` com tratamento explícito de `502/503/504` e estratégia sob medida para cada sistema:
  - **E-mail:** aceita `201` e `409` como sucesso.
  - **GitHub:** usa `PUT` idempotente (`200`).
  - **Chat:** envia sempre a mesma `Idempotency-Key` (`{pedido_id}:chat:{canal}:{email}`) em todas as tentativas, garantindo resposta `200` (`ja_existia`) após `grava_e_falha`.
  - **Nuvem:** como não há chave de idempotência, consulta `GET /nuvem/papeis?email=...` antes de toda tentativa de `POST`; se uma tentativa anterior gravou e devolveu `504`, a retentativa enxerga o papel já atribuído e não dispara novo `POST`, mantendo zero efeitos `duplicado` no registro.

### 4. Os quatro sistemas em paralelo

- **Arquivos e trechos:**
  - `esteira/workflow.py` — definição das tuplas `ramos_admissao` e `ramos_desligamento` ligadas aos nós `JoinNode` (`join_admissao` e `join_desligamento`) em `criar_workflow()` (linhas 456–494).
- **Por que não depende do modelo:** o paralelismo é estrutural no grafo `Workflow` do ADK v2. O fan-out dispara os ramos de E-mail, GitHub, Chat, Nuvem (e `ramo_sensiveis`) concorrentemente e o `JoinNode` sincroniza a conclusão de todos antes de avançar para `finalizar_pedido`, produzindo intervalos sobrepostos no `GET /admin/registro`.

### 5. Desligamento não deixa sobra

- **Arquivos e trechos:**
  - `esteira/politica.py` — `listar_recursos_desligamento()` (linhas 106–124), coletando todos os `times_github` e `canais` de todos os blocos da política (inclusive `sensiveis`).
  - `esteira/workflow.py` — nós `preparar_desligamento`, `revogar_email`, `revogar_github`, `revogar_chat` e `revogar_nuvem` (linhas 396–443).
  - `esteira/sistemas_client.py` — `remover_email`, `remover_membro_github`, `remover_membro_chat` e `revogar_todos_papeis_nuvem` (que lista via `GET /nuvem/papeis?email=...` e remove cada `id` individualmente com retry em `503/504`).
- **Por que não depende do modelo:** no desligamento, após confirmar o colaborador via MCP (`consultar_colaborador`), o grafo roteia deterministicamente para a revogação paralela nos quatro sistemas mirando exclusivamente o e-mail daquela pessoa e insistindo em caso de indisponibilidade, sem afetar nenhum outro colaborador.

---

## Como rodar

### Pré-requisitos

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/)
- Chave de API do Google AI Studio (`GOOGLE_API_KEY`)

### Configuração

1. Instale as dependências:
   ```bash
   uv sync
   ```
2. Copie o arquivo de exemplo e preencha sua chave do Google AI Studio:
   ```bash
   cp .env.example .env
   ```
   Variáveis disponíveis em `.env.example`:
   - `GOOGLE_API_KEY`: chave de API do Google AI Studio (obrigatória).
   - `GEMINI_MODEL`: modelo Gemini usado pelo agente extrator (padrão: `gemini-2.5-flash`).
   - `NIMBUS_SISTEMAS_URL`: URL dos sistemas simulados (padrão: `http://localhost:8100`).
   - `NIMBUS_DIRETORIO_MCP_URL`: URL do servidor MCP do diretório (padrão: `http://localhost:8765/mcp`).
   - `ESTEIRA_DB_PATH`: caminho do banco SQLite de sessões, pedidos e trilha (padrão: `var/esteira.db`).

### Subindo os serviços

Execute cada comando em um terminal separado, a partir da raiz do projeto:

1. **Sistemas simulados da Nimbus** (`http://localhost:8100`):
   ```bash
   uv run nimbus-sistemas
   ```
2. **Diretório corporativo via MCP** (`http://localhost:8765/mcp`):
   ```bash
   uv run nimbus-diretorio
   ```
3. **API da Esteira de Acessos** (`http://localhost:8000`):
   ```bash
   uv run esteira-api
   ```

### Rotas da API

- `POST /pedidos` — abre pedido de admissão ou desligamento em texto livre (`201`).
- `POST /pedidos/{pedido_id}/respostas` — responde pendência `dado_faltante` (`{"texto": "..."}`) ou `aprovacao` (`{"aprovado": true|false}`) (`200`, ou `409` se inválida/já respondida).
- `GET /pedidos/{pedido_id}` — consulta o estado consolidado do pedido (`200` ou `404`).
- `GET /pedidos/{pedido_id}/trilha` — consulta a trilha de auditoria em ordem cronológica (`200` ou `404`).
