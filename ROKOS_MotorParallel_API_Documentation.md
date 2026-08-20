# ROKOS — Motor Parallel 4.0.5 + API Quart 4.1.0

## 1. Visão geral

Este documento descreve o **MotorParallel 4.0.5 (`motor11.py`)** e sua camada HTTP/ASGI **Motor Parallel API 4.1.0 (`api_parallel.py`)**.

A API foi construída como uma camada de integração sobre o motor, sem alterar o núcleo do `motor11.py`.

```text
ROKO Router
     │
     ▼
Motor Parallel API 4.1.0
Quart + CORS + JSON + SSE
     │
     ▼
MotorParallel 4.0.5
     │
     ├── MotorDecisao
     ├── Executor
     ├── Filas
     └── Workers
```

### Componentes

| Componente | Versão | Responsabilidade |
|---|---:|---|
| `motor11.py` | 4.0.5 | Núcleo de execução/paralelismo |
| `api_parallel.py` | 4.1.0 | HTTP/ASGI, registry, filas, streaming |
| Quart | — | Servidor web assíncrono |
| Quart-CORS | — | CORS |
| SSE | — | Streaming de estado/resultado |
| ThreadPoolExecutor da API | até 16 workers | Impede que chamadas síncronas do motor bloqueiem o event loop |

---

# 2. MotorParallel 4.0.5

## 2.1 Objetivo

O `MotorParallel` recebe blocos de trabalho e decide automaticamente se devem ser executados de forma:

- sequencial;
- parcialmente paralela;
- totalmente paralela.

O motor usa `ThreadPoolExecutor` para a execução dos itens de um bloco paralelo.

O próprio motor declara os tipos de bloco `for`, `while`, `if`, `elif`, `else`, `try`, `bash`, `python` e `cuda`.

## 2.2 `Bloco`

Estrutura principal de execução:

```python
@dataclass
class Bloco:
    id: int
    tipo: TipoBloco
    dados: List[Any]
    funcao: Optional[Callable] = None
    independente: bool = True
    tamanho: int = 0
    complexidade: float = 0.0
    comando_bash: Optional[str] = None
    nome: str = ""
    timeout: float = 30.0
    prioridade: int = 5
    metadados: Dict = field(default_factory=dict)
```

Quando `tamanho` é `0` e existem dados, o próprio `Bloco` calcula o tamanho.

## 2.3 Tipos de bloco

| Tipo | Valor |
|---|---|
| `FOR` | `for` |
| `WHILE` | `while` |
| `IF` | `if` |
| `ELIF` | `elif` |
| `ELSE` | `else` |
| `TRY` | `try` |
| `BASH` | `bash` |
| `PYTHON` | `python` |
| `CUDA` | `cuda` |

## 2.4 Estratégias

O motor define:

- `SEQUENCIAL` → `sequencial`
- `PARALELO_TOTAL` → `paralelo_total`
- `PARALELO_PARCIAL` → `paralelo_parcial`
- `BASH` → `bash`
- `BASH_PARALELO` → `bash_paralelo`
- `CUDA` → `cuda`
- `CUDA_PARALELO` → `cuda_paralelo`
- `MONITORADO` → `monitorado`

### Decisão automática

No modo `auto`, para blocos `FOR` independentes com função:

- mais de 50 itens → `PARALELO_TOTAL`;
- mais de 10 itens → `PARALELO_PARCIAL`;
- caso contrário → `SEQUENCIAL`.

A quantidade de workers é derivada das cores disponíveis e limitada pelo próprio motor.

## 2.5 Execução

O executor segue este modelo:

```text
Bloco
  │
  ▼
MotorDecisao.decidir()
  │
  ├── SEQUENCIAL
  │      └── função(item)
  │
  └── PARALELO_*
         └── ThreadPoolExecutor
                ├── worker
                ├── worker
                ├── ...
                └── worker
```

## 2.6 Filas

Tipos de fila disponíveis:

- `fifo`
- `lifo`
- `prioridade`
- `deadline`
- `round_robin`

A `ConfiguracaoFila` suporta:

```text
max_size
max_workers
timeout
retry_delay
max_retries
throttle_rate
batch_size
backoff_multiplier
```

As filas possuem contadores de tarefas adicionadas, concluídas, falhas, cancelamentos, timeouts e retries.

## 2.7 API Python pública do motor

Métodos públicos principais:

- `criar_fila()`
- `submit()`
- `aguardar()`
- `status_filas()`
- `executar()`
- `gerar_relatorio()`
- `get_info()`

### `criar_fila()`

```python
fila_id = motor.criar_fila(
    "batch",
    ConfiguracaoFila(
        tipo=TipoFila.FIFO,
        max_workers=4
    )
)
```

### `executar()`

Execução direta:

```python
bloco = Bloco(
    id=1,
    tipo=TipoBloco.FOR,
    dados=list(range(20)),
    funcao=lambda x: x * 2
)

resultado = motor.executar(bloco)
```

### `submit()` + `aguardar()`

Execução através de fila:

```python
tarefa_id = motor.submit(bloco)

resultado = motor.aguardar(
    tarefa_id,
    timeout=30
)
```

### `status_filas()`

```python
status = motor.status_filas()
```

### `get_info()`

```python
info = motor.get_info()
```

Exemplo conceitual:

```json
{
  "nome": "MotorAPIServer",
  "versao": "4.0.5",
  "modo": "auto",
  "cores": 8,
  "filas": 1
}
```

---

# 3. Motor Parallel API 4.1.0

## 3.1 Objetivo

A API transforma o motor em um serviço HTTP/ASGI consumível pelo:

- ROKO Router;
- aplicações web;
- HTMX;
- scripts shell;
- outros agentes;
- outros módulos do ROKOv7.

### Base padrão

```text
http://127.0.0.1:3333
```

Produção pode usar Hypercorn:

```bash
hypercorn api_parallel:app --bind 0.0.0.0:3333
```

## 3.2 Dependências

```bash
pip install quart quart-cors hypercorn
```

## 3.3 Variáveis de ambiente

| Variável | Padrão | Função |
|---|---|---|
| `HOST` | `0.0.0.0` | Host |
| `PORT` | `3333` | Porta HTTP |
| `DEBUG` | `0` | Debug |
| `MOTOR_MODE` | `auto` | Modo do MotorParallel |
| `MOTOR_NAME` | `MotorAPIServer` | Nome da instância |
| `MOTOR_FUNCTIONS_FILE` | `funcoes_registradas.json` | Persistência |
| `API_EXECUTOR_WORKERS` | `16` | Workers da camada API |

---

# 4. Rotas

| `GET` | `/` |
| `GET` | `/health` |
| `GET` | `/info` |
| `GET` | `/functions` |
| `GET` | `/functions/detalhes` |
| `GET` | `/functions/<name>` |
| `POST` | `/register_function` |
| `DELETE` | `/unregister_function/<name>` |
| `POST` | `/submit` |
| `GET` | `/await/<int:task_id>` |
| `GET` | `/result/<int:task_id>` |
| `GET` | `/status` |
| `POST` | `/create_fila` |
| `POST` | `/execute` |
| `GET` | `/stream/<int:task_id>` |
| `GET` | `/docs` |
| `GET` | `/openapi.json` |

### Resumo funcional

```text
/                       visão geral
/health                 health check
/info                   informações do motor
/functions              registry
/functions/detalhes     metadata
/functions/<name>       detalhe de função
/register_function      registro dinâmico
/unregister_function    remoção
/submit                 enfileiramento
/await/<id>             espera bloqueante em background
/result/<id>            consulta não bloqueante
/stream/<id>            SSE
/status                 métricas + filas
/create_fila            cria fila
/execute                execução direta
/docs                   contrato da API
/openapi.json           OpenAPI mínimo
```

---

# 5. Contrato de `Bloco` JSON

O formato recomendado é:

```json
{
  "id": 1,
  "tipo": "for",
  "dados": [1, 2, 3, 4, 5],
  "funcao": "multiply_by_2",
  "independente": true,
  "nome": "dobrar"
}
```

Também é aceito o formato histórico:

```json
{
  "id": 1,
  "tipo": "for",
  "dados": [1, 2, 3],
  "funcao_nome": "square"
}
```

### Campos

| Campo | Obrigatório | Tipo |
|---|---|---|
| `id` | não | inteiro |
| `tipo` | não | string |
| `dados` | não | array |
| `funcao` | não | string |
| `funcao_nome` | não | string |
| `independente` | não | boolean |
| `tamanho` | não | inteiro |
| `complexidade` | não | número |
| `comando_bash` | não | string |
| `nome` | não | string |
| `timeout` | não | número |
| `prioridade` | não | inteiro |
| `metadados` | não | objeto |

A API resolve `funcao`/`funcao_nome` no registry e cria a `Callable` que o `motor11.py` espera.

---

# 6. Registry dinâmico

## Listar funções

```bash
curl -s http://127.0.0.1:3333/functions
```

Exemplo:

```json
{
  "ok": true,
  "total": 8,
  "functions": [
    "add_10",
    "add_5",
    "cube",
    "multiply_by_2",
    "multiply_by_3",
    "power_4",
    "square",
    "to_string"
  ]
}
```

## Detalhes

```bash
curl -s http://127.0.0.1:3333/functions/detalhes
```

## Registrar função

```bash
curl -s -X POST http://127.0.0.1:3333/register_function \
  -H "Content-Type: application/json" \
  -d '{
    "nome": "triple",
    "codigo": "def triple(x):\n    return x * 3",
    "descricao": "Multiplica por três",
    "persistir": true
  }'
```

A API executa o registro fora do event loop.

> **Segurança:** o endpoint aceita código Python via `exec()`. Use apenas em ambiente controlado e nunca exponha esse endpoint diretamente à Internet sem autenticação/sandbox adequada.

---

# 7. Execução direta

## `/execute`

É o caminho mais simples para executar um bloco sem acompanhar uma tarefa posteriormente.

```bash
curl -s -X POST http://127.0.0.1:3333/execute \
  -H "Content-Type: application/json" \
  -d '{
    "bloco": {
      "id": 1,
      "tipo": "for",
      "dados": [1,2,3,4,5],
      "funcao": "multiply_by_2"
    }
  }'
```

Resultado esperado:

```json
{
  "ok": true,
  "resultado": [2,4,6,8,10]
}
```

---

# 8. Tarefas assíncronas

## `/submit`

```bash
curl -s -X POST http://127.0.0.1:3333/submit \
  -H "Content-Type: application/json" \
  -d '{
    "bloco": {
      "id": 2,
      "tipo": "for",
      "dados": [1,2,3,4,5],
      "funcao": "square"
    }
  }'
```

Resposta:

```json
{
  "ok": true,
  "tarefa_id": 0,
  "fila_id": null,
  "stream": "/stream/0",
  "result": "/result/0",
  "await": "/await/0"
}
```

## `/await/<id>`

```bash
curl -s http://127.0.0.1:3333/await/0
```

## `/result/<id>`

Consulta sem bloquear:

```bash
curl -s http://127.0.0.1:3333/result/0
```

---

# 9. Streaming SSE

A API 4.1.0 expõe:

```text
GET /stream/<id>
```

Uso:

```bash
curl -N http://127.0.0.1:3333/stream/0
```

Eventos possíveis:

```text
connected
status
result
timeout
done
```

Exemplo:

```text
event: connected
data: {"tarefa_id":0,"status":"connected"}

event: status
data: {"tarefa_id":0,"status":"executando"}

event: status
data: {"tarefa_id":0,"status":"concluido","resultado_disponivel":true}

event: result
data: {"tarefa_id":0,"status":"concluido","resultado":[1,4,9,16,25]}

event: done
data: {"tarefa_id":0}
```

Parâmetros:

```text
?timeout=300
?heartbeat=1.0
```

Exemplo:

```bash
curl -N "http://127.0.0.1:3333/stream/0?timeout=60&heartbeat=0.5"
```

---

# 10. Filas

## Criar fila

```bash
curl -s -X POST http://127.0.0.1:3333/create_fila \
  -H "Content-Type: application/json" \
  -d '{
    "nome": "prioridade",
    "config": {
      "tipo": "prioridade",
      "max_workers": 4,
      "timeout": 30,
      "max_retries": 3
    }
  }'
```

Tipos disponíveis:

```text
fifo
lifo
prioridade
deadline
round_robin
```

---

# 11. Status e observabilidade

## `/status`

```bash
curl -s http://127.0.0.1:3333/status
```

A resposta separa:

```json
{
  "ok": true,
  "motor": {
    "total_filas": 1,
    "filas": {}
  },
  "api": {
    "api_versao": "4.1.0",
    "requests": 0,
    "errors": 0,
    "tasks_submitted": 0,
    "tasks_streamed": 0,
    "functions": 8
  }
}
```

Isso permite distinguir:

- métricas da API;
- métricas das filas;
- quantidade de tarefas;
- erros;
- streaming.

---

# 12. Health check

```bash
curl -s http://127.0.0.1:3333/health
```

Retorna:

```json
{
  "ok": true,
  "status": "healthy",
  "api_versao": "4.1.0",
  "motor_versao": "4.0.5"
}
```

---

# 13. Documentação automática da API

```bash
curl -s http://127.0.0.1:3333/docs
```

OpenAPI mínimo:

```bash
curl -s http://127.0.0.1:3333/openapi.json
```

Esses endpoints podem ser usados por ferramentas externas para descoberta automática da API.

---

# 14. Integração com ROKO Router

Arquitetura recomendada:

```text
                ROKO ROUTER
                 92 TOOLS
                     │
                     │ HTTP
                     ▼
             PARALLEL API :3333
                     │
          ┌──────────┼──────────┐
          │          │          │
       execute     submit     stream
          │          │          │
          └──────────┼──────────┘
                     ▼
              MotorParallel
                     │
               decisão auto
                     │
              ┌──────┴──────┐
              ▼             ▼
          sequencial     paralelo
                            │
                       workers
```

O Router deve tratar a API como uma capacidade de execução, não como implementação do motor.

### Exemplo conceitual

```python
def parallel_execute(bloco):
    return requests.post(
        "http://127.0.0.1:3333/execute",
        json={"bloco": bloco},
        timeout=120,
    ).json()
```

Para tarefas longas:

```python
submit = requests.post(
    "http://127.0.0.1:3333/submit",
    json={"bloco": bloco},
).json()

task_id = submit["tarefa_id"]
```

Depois o Router pode escolher entre:

```text
/result/<id>
/await/<id>
/stream/<id>
```

---

# 15. Teste rápido completo

```bash
BASE=http://127.0.0.1:3333

echo "=== HEALTH ==="
curl -s "$BASE/health"
echo

echo "=== FUNCTIONS ==="
curl -s "$BASE/functions"
echo

echo "=== EXECUTE ==="
curl -s -X POST "$BASE/execute" \
  -H "Content-Type: application/json" \
  -d '{
    "bloco": {
      "id": 1,
      "tipo": "for",
      "dados": [1,2,3,4,5],
      "funcao": "multiply_by_2"
    }
  }'
echo

echo "=== SUBMIT ==="
curl -s -X POST "$BASE/submit" \
  -H "Content-Type: application/json" \
  -d '{
    "bloco": {
      "id": 2,
      "tipo": "for",
      "dados": [1,2,3,4,5],
      "funcao": "square"
    }
  }'
echo

echo "=== STATUS ==="
curl -s "$BASE/status"
echo
```

---

# 16. Modelo mental

A divisão de responsabilidades deve permanecer:

```text
motor11.py
    │
    ├── decisão
    ├── execução
    ├── filas
    ├── workers
    └── resultados

api_parallel.py
    │
    ├── HTTP
    ├── JSON
    ├── registry
    ├── persistência
    ├── CORS
    ├── SSE
    ├── métricas
    └── descoberta

ROKO Router
    │
    ├── seleção da capacidade
    └── orquestração
```

O princípio central é:

> **A API expõe o motor; ela não substitui o motor.**

---

# 17. Estado validado no ROKOv7

Durante os testes da versão 4.1.0:

```text
API:               4.1.0
Motor:             4.0.5
Functions:         8
Fila default:      FIFO
Workers observados: 4
Tarefas concluídas: 7
Falhas:             0
Retries:            0
Timeouts:           0
```

Teste observado:

```text
POST /submit
    ↓
tarefa_id
    ↓
fila default
    ↓
MotorParallel
    ↓
worker
    ↓
resultado
```

A API também expõe o caminho SSE:

```text
/stream/<id>
```

---

# 18. Arquivos

```text
ROKOv7/
└── MODULES/
    └── PARALLEL/
        ├── motor11.py
        └── api_parallel.py
```

## Referência

**Motor:** MotorParallel v4.0.5  
**API:** Motor Parallel API v4.1.0  
**Transporte:** HTTP/JSON + SSE  
**Servidor:** Quart/ASGI  
**CORS:** habilitado  
**Objetivo:** integração modular com o ROKO Router / ROKOv7
