#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ROKO / MOTOR PARALLEL API v4.1.0
================================
API HTTP/ASGI para o MotorParallel 4.0.5 (motor11.py).

Princípios:
- NÃO altera o motor11.py.
- Quart + quart-cors.
- Execução síncrona do motor fora do event loop via ThreadPoolExecutor.
- Registro dinâmico de funções/tools.
- Persistência opcional das funções registradas.
- Compatibilidade com o contrato antigo (/info, /functions, /submit, etc.).
- Suporte a /functions e /functions/detalhes.
- Suporte a execução direta (/execute) e filas (/submit + /await).
- Server-Sent Events (SSE) para streaming de tarefas em /stream/<id>.
- Endpoints de health, métricas, documentação e OpenAPI mínimo.

IMPORTANTE SOBRE O CONTRATO DO BLOCO
------------------------------------
O campo recomendado para a função é:
    "funcao": "multiply_by_2"

Também aceitamos o formato histórico:
    "funcao_nome": "multiply_by_2"

A API resolve o nome contra o registry local antes de criar o Bloco.
Isso corrige o comportamento anterior em que o JSON podia chegar ao motor
sem uma callable associada.

Dependências:
    pip install quart quart-cors hypercorn

Execução:
    python3 api_parallel_v2.py

Ou:
    hypercorn api_parallel_v2:app --bind 0.0.0.0:3333
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from quart import Quart, jsonify, request, Response
from quart_cors import cors

try:
    from motor11 import (
        MotorParallel,
        Bloco,
        TipoBloco,
        ConfiguracaoFila,
        TipoFila,
        StatusExecucao,
        TaskTimeoutError,
        TaskCanceledError,
        TaskFailedError,
    )
except Exception as exc:  # pragma: no cover
    raise RuntimeError(
        "Não consegui importar motor11.py. Coloque a API na mesma pasta do motor11.py."
    ) from exc


API_VERSION = "4.1.0"
def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


MOTOR_VERSION = "4.0.5"
DEFAULT_HOST = os.getenv("HOST", "0.0.0.0")
DEFAULT_PORT = int(os.getenv("PORT", "3333"))
DEBUG = os.getenv("DEBUG", "0") == "1"
PERSIST_FILE = Path(os.getenv("MOTOR_FUNCTIONS_FILE", "funcoes_registradas.json"))
MAX_WORKERS = max(4, int(os.getenv("API_EXECUTOR_WORKERS", "16")))

app = Quart(__name__)
app = cors(app, allow_origin="*")

# ---------------------------------------------------------------------------
# Estado global / contexto
# ---------------------------------------------------------------------------
@dataclass
class RuntimeState:
    started_at: str = field(default_factory=lambda: utc_now())
    requests: int = 0
    errors: int = 0
    tasks_submitted: int = 0
    tasks_streamed: int = 0
    functions_registered: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def inc(self, name: str, value: int = 1) -> None:
        with self.lock:
            setattr(self, name, getattr(self, name) + value)


state = RuntimeState()

# Executor separado: Quart continua responsivo enquanto o motor espera/roda.
EXECUTOR = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="motor-api")

# Instância única do motor.
motor = MotorParallel(
    modo=os.getenv("MOTOR_MODE", "auto"),
    nome=os.getenv("MOTOR_NAME", "MotorAPIServer"),
)

# ---------------------------------------------------------------------------
# Registry dinâmico de funções
# ---------------------------------------------------------------------------
Function = Callable[[Any], Any]
_FUNCTIONS: Dict[str, Function] = {}
_FUNCTION_META: Dict[str, Dict[str, Any]] = {}
_FUNCTION_LOCK = threading.RLock()


def _call_function(func: Function, value: Any) -> Any:
    """Executa função item-a-item; suporta sync e async."""
    result = func(value)
    if inspect.isawaitable(result):
        # O motor11 é síncrono; este caminho raramente será usado.
        return asyncio.run(result)
    return result


def register_function(name: str, func: Function, *, description: str = "", persist: bool = False) -> Dict[str, Any]:
    if not name or not callable(func):
        raise ValueError("nome e função chamável são obrigatórios")

    with _FUNCTION_LOCK:
        _FUNCTIONS[name] = func
        _FUNCTION_META[name] = {
            "nome": name,
            "descricao": description or (inspect.getdoc(func) or "Sem documentação"),
            "parametros": str(inspect.signature(func)),
            "tipo": type(func).__name__,
            "registrada_em": utc_now(),
        }
        state.inc("functions_registered")

        if persist:
            persist_function(name, func)

        print(f"✅ Função registrada: {name}")
        return function_details(name)


def unregister_function(name: str, *, persist: bool = True) -> bool:
    with _FUNCTION_LOCK:
        existed = name in _FUNCTIONS
        _FUNCTIONS.pop(name, None)
        _FUNCTION_META.pop(name, None)
        if existed and persist:
            remove_persisted_function(name)
        return existed


def function_details(name: str) -> Dict[str, Any]:
    with _FUNCTION_LOCK:
        if name not in _FUNCTIONS:
            raise KeyError(f"Função '{name}' não encontrada")
        return dict(_FUNCTION_META[name])


def list_functions() -> List[str]:
    with _FUNCTION_LOCK:
        return sorted(_FUNCTIONS.keys())


def get_function(name: str) -> Optional[Function]:
    with _FUNCTION_LOCK:
        return _FUNCTIONS.get(name)


def persist_function(name: str, func: Function) -> None:
    """Persistência textual simples quando a função veio por código fonte."""
    source = getattr(func, "__motor_source__", None)
    if not source:
        return
    try:
        data = {}
        if PERSIST_FILE.exists():
            data = json.loads(PERSIST_FILE.read_text(encoding="utf-8"))
        data[name] = source
        PERSIST_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"⚠️ Falha ao persistir '{name}': {exc}")


def remove_persisted_function(name: str) -> None:
    try:
        if not PERSIST_FILE.exists():
            return
        data = json.loads(PERSIST_FILE.read_text(encoding="utf-8"))
        if name in data:
            data.pop(name)
            PERSIST_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as exc:
        print(f"⚠️ Falha ao remover persistência de '{name}': {exc}")


def load_persisted_functions() -> None:
    if not PERSIST_FILE.exists():
        return
    try:
        data = json.loads(PERSIST_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return
        for name, code in data.items():
            try:
                namespace: Dict[str, Any] = {}
                exec(code, namespace)  # compatível com a API existente
                func = namespace.get(name)
                if callable(func):
                    setattr(func, "__motor_source__", code)
                    register_function(name, func, persist=False)
                    print(f"📂 Função carregada: {name}")
            except Exception as exc:
                print(f"⚠️ Erro ao carregar função '{name}': {exc}")
    except Exception as exc:
        print(f"⚠️ Erro ao abrir persistência: {exc}")


# Funções padrão usadas no teu servidor atual.
def multiply_by_2(x):
    return x * 2


def square(x):
    return x ** 2


def add_10(x):
    return x + 10


def to_string(x):
    return str(x)


def cube(x):
    return x ** 3


def power_4(x):
    return x ** 4


def add_5(x):
    return x + 5


def multiply_by_3(x):
    return x * 3


for _name, _func in {
    "multiply_by_2": multiply_by_2,
    "square": square,
    "add_10": add_10,
    "to_string": to_string,
    "cube": cube,
    "power_4": power_4,
    "add_5": add_5,
    "multiply_by_3": multiply_by_3,
}.items():
    register_function(_name, _func, description=f"Função padrão: {_name}")

load_persisted_functions()


# ---------------------------------------------------------------------------
# Configuração / serialização do motor
# ---------------------------------------------------------------------------

def enum_value(value: Any) -> Any:
    return getattr(value, "value", value)


def jsonable(value: Any) -> Any:
    if hasattr(value, "value"):
        return value.value
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    return value


def build_block(payload: Dict[str, Any]) -> Bloco:
    if not isinstance(payload, dict):
        raise ValueError("'bloco' precisa ser um objeto JSON")

    raw_type = str(payload.get("tipo", "for")).lower()
    try:
        tipo = TipoBloco(raw_type)
    except ValueError as exc:
        raise ValueError(f"Tipo de bloco inválido: {raw_type}") from exc

    # Compatibilidade: aceita tanto funcao quanto funcao_nome.
    func_name = payload.get("funcao") or payload.get("funcao_nome")
    func = None
    if isinstance(func_name, str) and func_name.strip():
        func_name = func_name.strip()
        func = get_function(func_name)
        if func is None:
            raise ValueError(f"Função '{func_name}' não registrada")

        # O motor11 chama bloco.funcao(item). O wrapper uniformiza a chamada.
        original = func
        func = lambda item, _f=original: _call_function(_f, item)

    return Bloco(
        id=int(payload.get("id", 0)),
        tipo=tipo,
        dados=payload.get("dados", []) or [],
        funcao=func,
        independente=bool(payload.get("independente", True)),
        tamanho=int(payload.get("tamanho", 0) or 0),
        complexidade=float(payload.get("complexidade", 0.0) or 0.0),
        comando_bash=payload.get("comando_bash"),
        nome=str(payload.get("nome") or f"Bloco_{payload.get('id', 0)}"),
        timeout=float(payload.get("timeout", 30.0) or 30.0),
        prioridade=int(payload.get("prioridade", 5) or 5),
        metadados=payload.get("metadados", {}) or {},
    )


def build_queue_config(payload: Optional[Dict[str, Any]]) -> ConfiguracaoFila:
    data = payload or {}
    tipo_raw = str(data.get("tipo", "fifo")).lower()
    try:
        tipo = TipoFila(tipo_raw)
    except ValueError as exc:
        raise ValueError(f"Tipo de fila inválido: {tipo_raw}") from exc

    return ConfiguracaoFila(
        tipo=tipo,
        max_size=int(data.get("max_size", -1)),
        max_workers=int(data.get("max_workers", 4)),
        timeout=float(data.get("timeout", 30.0)),
        retry_delay=float(data.get("retry_delay", 1.0)),
        max_retries=int(data.get("max_retries", 3)),
        throttle_rate=int(data.get("throttle_rate", 0)),
        batch_size=int(data.get("batch_size", 1)),
        backoff_multiplier=float(data.get("backoff_multiplier", 2.0)),
    )


def queue_status_snapshot() -> Dict[str, Any]:
    return jsonable(motor.status_filas())


def task_snapshot(task_id: int) -> Dict[str, Any]:
    """Inspeção tolerante das estruturas internas existentes do motor11."""
    snap: Dict[str, Any] = {
        "tarefa_id": task_id,
        "status": "desconhecido",
        "fila_id": None,
        "resultado_disponivel": False,
        "erro": None,
    }

    for fila_id, fila in motor.gerenciador_filas._filas.items():
        containers = []
        for attr in ("_tarefas", "_fila", "_heap"):
            try:
                value = getattr(fila, attr)
                if isinstance(value, dict):
                    containers.extend(value.values())
                else:
                    containers.extend(list(value))
            except Exception:
                pass

        # Filas de prioridade/deadline guardam tuplas (prioridade, contador, tarefa).
        expanded = []
        for item in containers:
            if isinstance(item, tuple) and item:
                candidate = item[-1]
            else:
                candidate = item
            expanded.append(candidate)

        try:
            for tarefa in expanded:
                if getattr(tarefa, "id", None) == task_id:
                    snap.update({
                        "status": enum_value(tarefa.status),
                        "fila_id": fila_id,
                        "resultado_disponivel": tarefa.resultado is not None,
                        "erro": tarefa.erro,
                    })
                    return snap
        except Exception:
            pass

        try:
            if task_id in fila._tarefas_concluidas:
                snap.update({
                    "status": "concluido",
                    "fila_id": fila_id,
                    "resultado_disponivel": True,
                })
                return snap
        except Exception:
            pass

    # O executor também mantém cache do resultado.
    try:
        if task_id in motor.executor._resultados_cache:
            snap.update({"status": "concluido", "resultado_disponivel": True})
    except Exception:
        pass

    return snap


def execute_block(payload: Dict[str, Any]) -> List[Any]:
    bloco = build_block(payload)
    return motor.executar(bloco)


def submit_block(payload: Dict[str, Any], fila_id: Optional[int], prioridade: int, deadline: Optional[float]) -> int:
    bloco = build_block(payload)
    return motor.submit(bloco, fila_id=fila_id, prioridade=prioridade, deadline=deadline)


def await_task(task_id: int, timeout: Optional[float]) -> Any:
    return motor.aguardar(task_id, timeout=timeout)


def get_result(task_id: int) -> Any:
    return motor.gerenciador_filas.obter_resultado(task_id)


def run_sync(fn: Callable[..., Any], *args, **kwargs) -> Any:
    return fn(*args, **kwargs)


# ---------------------------------------------------------------------------
# Erros / helpers HTTP
# ---------------------------------------------------------------------------
def api_error(message: str, status_code: int = 400, **extra):
    payload = {"ok": False, "erro": message, **extra}
    state.inc("errors")
    return jsonify(payload), status_code


def api_ok(payload: Optional[Dict[str, Any]] = None, status_code: int = 200):
    state.inc("requests")
    data = {"ok": True}
    if payload:
        data.update(payload)
    return jsonify(jsonable(data)), status_code


async def read_json() -> Dict[str, Any]:
    data = await request.get_json(force=True, silent=True)
    if data is None:
        raise ValueError("JSON inválido ou ausente")
    if not isinstance(data, dict):
        raise ValueError("O corpo JSON precisa ser um objeto")
    return data


# ---------------------------------------------------------------------------
# Compatibilidade de rotas + novas rotas
# ---------------------------------------------------------------------------
@app.get("/")
async def home():
    state.inc("requests")
    return jsonify({
        "ok": True,
        "nome": "Motor API Server",
        "api_versao": API_VERSION,
        "motor": "MotorParallel",
        "motor_versao": MOTOR_VERSION,
        "status": "online",
        "host": DEFAULT_HOST,
        "porta": DEFAULT_PORT,
        "modo": motor.modo,
        "cores": motor.get_info().get("cores"),
        "funcoes_total": len(list_functions()),
        "endpoints": {
            "health": "/health",
            "info": "/info",
            "functions": "/functions",
            "register": "/register_function",
            "submit": "/submit",
            "await": "/await/<id>",
            "result": "/result/<id>",
            "stream": "/stream/<id>",
            "status": "/status",
            "create_queue": "/create_fila",
            "execute": "/execute",
            "docs": "/docs",
            "openapi": "/openapi.json",
        },
    })


@app.get("/health")
async def health():
    state.inc("requests")
    return jsonify({
        "ok": True,
        "status": "healthy",
        "api_versao": API_VERSION,
        "motor_versao": MOTOR_VERSION,
        "time": utc_now(),
        "uptime_started_at": state.started_at,
    })


@app.get("/info")
async def info():
    state.inc("requests")
    data = motor.get_info()
    data.update({"api_versao": API_VERSION, "motor_api": "Quart/CORS/SSE"})
    return jsonify(jsonable(data))


@app.get("/functions")
async def functions_endpoint():
    state.inc("requests")
    names = list_functions()
    return jsonify({"ok": True, "total": len(names), "functions": names})


@app.get("/functions/detalhes")
async def functions_details_endpoint():
    state.inc("requests")
    details = {name: function_details(name) for name in list_functions()}
    return jsonify({"ok": True, "total": len(details), "detalhes": details})


@app.get("/functions/<name>")
async def function_detail_endpoint(name: str):
    state.inc("requests")
    try:
        return jsonify({"ok": True, "function": function_details(name)})
    except KeyError:
        return api_error(f"Função '{name}' não encontrada", 404)


@app.post("/register_function")
async def register_function_endpoint():
    try:
        payload = await read_json()
        name = payload.get("nome") or payload.get("name")
        code = payload.get("codigo") or payload.get("code")
        description = str(payload.get("descricao") or payload.get("description") or "")
        persist = bool(payload.get("persistir", payload.get("persist", True)))

        if not name or not code:
            return api_error("Campos 'nome'/'name' e 'codigo'/'code' são obrigatórios", 400)

        def register_sync() -> Dict[str, Any]:
            namespace: Dict[str, Any] = {}
            exec(str(code), namespace)
            func = namespace.get(name)
            if not callable(func):
                raise ValueError(f"'{name}' não é uma função definida no código")
            setattr(func, "__motor_source__", str(code))
            return register_function(name, func, description=description, persist=persist)

        result = await asyncio.get_running_loop().run_in_executor(EXECUTOR, register_sync)
        return api_ok({"mensagem": f"Função '{name}' registrada", "function": result}, 201)
    except Exception as exc:
        return api_error(str(exc), 400)


@app.delete("/unregister_function/<name>")
async def unregister_function_endpoint(name: str):
    try:
        loop = asyncio.get_running_loop()
        removed = await loop.run_in_executor(EXECUTOR, unregister_function, name)
        if not removed:
            return api_error(f"Função '{name}' não encontrada", 404)
        return api_ok({"mensagem": f"Função '{name}' removida", "functions": list_functions()})
    except Exception as exc:
        return api_error(str(exc), 400)


@app.post("/submit")
async def submit_endpoint():
    try:
        payload = await read_json()
        bloco = payload.get("bloco")
        if not bloco:
            return api_error("Campo 'bloco' é obrigatório", 400)

        fila_id = payload.get("fila_id")
        prioridade = int(payload.get("prioridade", 5))
        deadline = payload.get("deadline")

        loop = asyncio.get_running_loop()
        task_id = await loop.run_in_executor(
            EXECUTOR, submit_block, bloco, fila_id, prioridade, deadline
        )
        state.inc("tasks_submitted")

        return api_ok({
            "tarefa_id": task_id,
            "fila_id": fila_id,
            "stream": f"/stream/{task_id}",
            "result": f"/result/{task_id}",
            "await": f"/await/{task_id}",
        }, 201)
    except Exception as exc:
        return api_error(str(exc), 400)


@app.get("/await/<int:task_id>")
async def await_endpoint(task_id: int):
    timeout = request.args.get("timeout", type=float)
    try:
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(EXECUTOR, await_task, task_id, timeout)
        return jsonify({"ok": True, "tarefa_id": task_id, "resultado": jsonable(result)})
    except TaskTimeoutError as exc:
        return jsonify({"ok": False, "status": "timeout", "erro": str(exc)}), 408
    except TaskCanceledError as exc:
        return jsonify({"ok": False, "status": "cancelado", "erro": str(exc)}), 410
    except TaskFailedError as exc:
        return jsonify({"ok": False, "status": "falha", "erro": str(exc)}), 500
    except Exception as exc:
        return jsonify({"ok": False, "erro": str(exc)}), 400


@app.get("/result/<int:task_id>")
async def result_endpoint(task_id: int):
    try:
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(EXECUTOR, get_result, task_id)
        if result is None:
            return jsonify({"ok": True, "tarefa_id": task_id, "disponivel": False})
        return jsonify({
            "ok": True,
            "tarefa_id": task_id,
            "disponivel": True,
            "resultado": jsonable(result),
        })
    except Exception as exc:
        return api_error(str(exc), 400)


@app.get("/status")
async def status_endpoint():
    state.inc("requests")
    return jsonify({
        "ok": True,
        "motor": queue_status_snapshot(),
        "api": {
            "api_versao": API_VERSION,
            "requests": state.requests,
            "errors": state.errors,
            "tasks_submitted": state.tasks_submitted,
            "tasks_streamed": state.tasks_streamed,
            "functions": len(list_functions()),
        },
    })


@app.post("/create_fila")
async def create_queue_endpoint():
    try:
        payload = await read_json()
        name = payload.get("nome") or payload.get("name")
        config = payload.get("config", {})
        if not name:
            return api_error("Campo 'nome'/'name' é obrigatório", 400)
        cfg = build_queue_config(config)
        loop = asyncio.get_running_loop()
        fila_id = await loop.run_in_executor(EXECUTOR, motor.criar_fila, str(name), cfg)
        return api_ok({"fila_id": fila_id, "nome": name, "config": jsonable(cfg.__dict__)}, 201)
    except Exception as exc:
        return api_error(str(exc), 400)


@app.post("/execute")
async def execute_endpoint():
    try:
        payload = await read_json()
        bloco = payload.get("bloco")
        if not bloco:
            return api_error("Campo 'bloco' é obrigatório", 400)
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(EXECUTOR, execute_block, bloco)
        return api_ok({"resultado": jsonable(result)}, 200)
    except Exception as exc:
        return api_error(str(exc), 400)


@app.get("/stream/<int:task_id>")
async def stream_task(task_id: int):
    """Server-Sent Events: acompanha uma tarefa até concluir."""
    state.inc("tasks_streamed")

    async def event_stream():
        last_status = None
        started = time.monotonic()
        max_seconds = float(request.args.get("timeout", default="300"))
        heartbeat = float(request.args.get("heartbeat", default="1.0"))

        yield "event: connected\ndata: " + json.dumps({
            "tarefa_id": task_id,
            "status": "connected",
            "time": utc_now(),
        }) + "\n\n"

        while True:
            if time.monotonic() - started > max_seconds:
                yield "event: timeout\ndata: " + json.dumps({
                    "tarefa_id": task_id,
                    "status": "timeout",
                }) + "\n\n"
                return

            snap = task_snapshot(task_id)
            status = snap.get("status")

            if status != last_status:
                yield "event: status\ndata: " + json.dumps(jsonable(snap), ensure_ascii=False) + "\n\n"
                last_status = status

            result = None
            if snap.get("resultado_disponivel"):
                loop = asyncio.get_running_loop()
                result = await loop.run_in_executor(EXECUTOR, get_result, task_id)
                if result is not None:
                    yield "event: result\ndata: " + json.dumps({
                        "tarefa_id": task_id,
                        "status": "concluido",
                        "resultado": jsonable(result),
                    }, ensure_ascii=False) + "\n\n"
                    yield "event: done\ndata: " + json.dumps({"tarefa_id": task_id}) + "\n\n"
                    return

            if status in {"falha", "cancelado", "timeout"}:
                yield "event: done\ndata: " + json.dumps(jsonable(snap), ensure_ascii=False) + "\n\n"
                return

            yield ": heartbeat " + utc_now() + "\n\n"
            await asyncio.sleep(max(0.1, heartbeat))

    return Response(
        event_stream(),
        content_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/docs")
async def docs_endpoint():
    state.inc("requests")
    return jsonify({
        "name": "Motor Parallel API",
        "api_version": API_VERSION,
        "motor_version": MOTOR_VERSION,
        "transport": "HTTP/JSON + Server-Sent Events",
        "base_url": f"http://127.0.0.1:{DEFAULT_PORT}",
        "routes": [
            {"method": "GET", "path": "/", "description": "Visão geral"},
            {"method": "GET", "path": "/health", "description": "Health check"},
            {"method": "GET", "path": "/info", "description": "Informações do motor"},
            {"method": "GET", "path": "/functions", "description": "Lista funções"},
            {"method": "GET", "path": "/functions/detalhes", "description": "Detalhes das funções"},
            {"method": "GET", "path": "/functions/<name>", "description": "Detalhes de uma função"},
            {"method": "POST", "path": "/register_function", "description": "Registra função dinamicamente"},
            {"method": "DELETE", "path": "/unregister_function/<name>", "description": "Remove função"},
            {"method": "POST", "path": "/submit", "description": "Enfileira bloco"},
            {"method": "GET", "path": "/await/<id>", "description": "Aguarda conclusão"},
            {"method": "GET", "path": "/result/<id>", "description": "Consulta não-bloqueante"},
            {"method": "GET", "path": "/stream/<id>", "description": "SSE da tarefa"},
            {"method": "GET", "path": "/status", "description": "Status das filas e API"},
            {"method": "POST", "path": "/create_fila", "description": "Cria fila"},
            {"method": "POST", "path": "/execute", "description": "Executa bloco diretamente"},
            {"method": "GET", "path": "/docs", "description": "Documentação JSON"},
            {"method": "GET", "path": "/openapi.json", "description": "OpenAPI mínimo"},
        ],
        "block_schema": {
            "id": "int",
            "tipo": "for|while|if|elif|else|try|bash|python|cuda",
            "dados": "array",
            "funcao": "nome do registry",
            "funcao_nome": "alias histórico de funcao",
            "independente": "bool",
            "tamanho": "int opcional",
            "complexidade": "float opcional",
            "comando_bash": "string opcional",
            "nome": "string opcional",
            "timeout": "float opcional",
            "prioridade": "int opcional",
            "metadados": "object opcional",
        },
        "sse_events": ["connected", "status", "result", "timeout", "done"],
    })


@app.get("/openapi.json")
async def openapi_endpoint():
    state.inc("requests")
    return jsonify({
        "openapi": "3.0.3",
        "info": {"title": "Motor Parallel API", "version": API_VERSION},
        "servers": [{"url": f"http://127.0.0.1:{DEFAULT_PORT}"}],
        "paths": {
            "/": {"get": {"summary": "Overview"}},
            "/health": {"get": {"summary": "Health"}},
            "/info": {"get": {"summary": "Motor info"}},
            "/functions": {"get": {"summary": "Function registry"}},
            "/functions/{name}": {"get": {"summary": "Function details"}},
            "/register_function": {"post": {"summary": "Register function"}},
            "/unregister_function/{name}": {"delete": {"summary": "Unregister function"}},
            "/submit": {"post": {"summary": "Submit task"}},
            "/await/{id}": {"get": {"summary": "Wait for task"}},
            "/result/{id}": {"get": {"summary": "Get task result"}},
            "/stream/{id}": {"get": {"summary": "Task SSE stream"}},
            "/status": {"get": {"summary": "Queue status"}},
            "/create_fila": {"post": {"summary": "Create queue"}},
            "/execute": {"post": {"summary": "Execute block directly"}},
        },
    })


@app.before_request
async def _before_request():
    # Mantém o contador global sem interferir nas respostas.
    return None


@app.after_serving
async def _shutdown():
    EXECUTOR.shutdown(wait=False, cancel_futures=False)


if __name__ == "__main__":
    print("\n" + "=" * 72)
    print(f"🚀 MotorAPIServer API v{API_VERSION}")
    print(f"🧠 MotorParallel v{MOTOR_VERSION}")
    print(f"🌐 http://127.0.0.1:{DEFAULT_PORT}")
    print(f"⚙️ Modo: {motor.modo.upper()}")
    print(f"🧵 API workers: {MAX_WORKERS}")
    print(f"📚 Funções: {len(list_functions())}")
    print("📡 Streaming: SSE /stream/<id>")
    print("=" * 72)
    print("✅ Servidor pronto\n")
    app.run(host=DEFAULT_HOST, port=DEFAULT_PORT, debug=DEBUG)
