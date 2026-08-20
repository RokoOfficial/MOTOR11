#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Motor API - Exposição do MotorParallel via Quart (async) com CORS
Versão 2.0.2 - DEFINITIVAMENTE CORRIGIDO
"""

import asyncio
import json
import time
import inspect
import os
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Any, Optional, Callable, List
from datetime import datetime

from quart import Quart, request, jsonify
from quart_cors import cors

# Importa o motor
from motor11 import (
    MotorParallel, Bloco, TipoBloco, ConfiguracaoFila,
    TipoFila, StatusExecucao, Tarefa,
    TaskTimeoutError, TaskFailedError, TaskCanceledError
)

# ============================================================
# REGISTRO DE FUNÇÕES
# ============================================================

_FUNCTION_REGISTRY: Dict[str, Callable] = {}
_ARQUIVO_PERSISTENCIA = "funcoes_registradas.json"

def register_function(name: str, func: Callable) -> None:
    """Registra uma função no registro global"""
    _FUNCTION_REGISTRY[name] = func
    print(f"✅ Função registrada: {name}")

def get_function(name: str) -> Optional[Callable]:
    """Obtém uma função registrada pelo nome"""
    return _FUNCTION_REGISTRY.get(name)

def list_functions() -> List[str]:
    """Lista todos os nomes de funções registradas"""
    return list(_FUNCTION_REGISTRY.keys())

def get_function_details(name: str) -> Optional[Dict]:
    """Obtém detalhes de uma função específica"""
    func = _FUNCTION_REGISTRY.get(name)
    if not func:
        return None
    
    sig = inspect.signature(func)
    return {
        'nome': name,
        'parametros': str(sig),
        'tipo': str(type(func).__name__),
        'doc': func.__doc__ or 'Sem documentação'
    }

# ============================================================
# PERSISTÊNCIA DE FUNÇÕES
# ============================================================

def carregar_funcoes_persistidas():
    """Carrega funções salvas em arquivo JSON"""
    try:
        if not os.path.exists(_ARQUIVO_PERSISTENCIA):
            return
        
        with open(_ARQUIVO_PERSISTENCIA, 'r', encoding='utf-8') as f:
            dados = json.load(f)
        
        for nome, codigo in dados.items():
            try:
                namespace = {}
                exec(codigo, namespace)
                if nome in namespace and callable(namespace[nome]):
                    register_function(nome, namespace[nome])
                    print(f"📂 Função carregada: {nome}")
            except Exception as e:
                print(f"⚠️ Erro ao carregar função {nome}: {e}")
                
    except Exception as e:
        print(f"⚠️ Erro ao carregar funções persistidas: {e}")

def salvar_funcao_persistida(nome: str, codigo: str):
    """Salva uma função em arquivo JSON"""
    try:
        if os.path.exists(_ARQUIVO_PERSISTENCIA):
            with open(_ARQUIVO_PERSISTENCIA, 'r', encoding='utf-8') as f:
                dados = json.load(f)
        else:
            dados = {}
        
        dados[nome] = codigo
        
        with open(_ARQUIVO_PERSISTENCIA, 'w', encoding='utf-8') as f:
            json.dump(dados, f, indent=2, ensure_ascii=False)
        
        print(f"💾 Função persistida: {nome}")
        
    except Exception as e:
        print(f"⚠️ Erro ao persistir função {nome}: {e}")

def remover_funcao_persistida(nome: str):
    """Remove uma função do arquivo de persistência"""
    try:
        if not os.path.exists(_ARQUIVO_PERSISTENCIA):
            return
        
        with open(_ARQUIVO_PERSISTENCIA, 'r', encoding='utf-8') as f:
            dados = json.load(f)
        
        if nome in dados:
            del dados[nome]
            
            with open(_ARQUIVO_PERSISTENCIA, 'w', encoding='utf-8') as f:
                json.dump(dados, f, indent=2, ensure_ascii=False)
            
            print(f"🗑️ Função removida da persistência: {nome}")
            
    except Exception as e:
        print(f"⚠️ Erro ao remover função persistida {nome}: {e}")

# ============================================================
# FUNÇÕES PADRÃO
# ============================================================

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

# Registra funções padrão
register_function("multiply_by_2", multiply_by_2)
register_function("square", square)
register_function("add_10", add_10)
register_function("to_string", to_string)
register_function("cube", cube)
register_function("power_4", power_4)
register_function("add_5", add_5)
register_function("multiply_by_3", multiply_by_3)

# ============================================================
# WRAPPERS
# ============================================================

def bloco_from_json(data: Dict[str, Any]) -> Bloco:
    func = None
    if 'funcao_nome' in data and data['funcao_nome']:
        func = get_function(data['funcao_nome'])
        if func is None:
            raise ValueError(f"Função '{data['funcao_nome']}' não registrada.")

    tipo_str = data.get('tipo', 'for').lower()
    try:
        tipo = TipoBloco(tipo_str)
    except ValueError:
        raise ValueError(f"Tipo de bloco inválido: {tipo_str}")

    return Bloco(
        id=data.get('id', 0),
        tipo=tipo,
        dados=data.get('dados', []),
        funcao=func,
        independente=data.get('independente', True),
        tamanho=data.get('tamanho', 0),
        complexidade=data.get('complexidade', 0.0),
        comando_bash=data.get('comando_bash', None),
        nome=data.get('nome', f"Bloco_{data.get('id', 0)}"),
        timeout=data.get('timeout', 30.0),
        prioridade=data.get('prioridade', 5),
        metadados=data.get('metadados', {})
    )

def configuracao_fila_from_json(data: Dict[str, Any]) -> ConfiguracaoFila:
    tipo_str = data.get('tipo', 'fifo').lower()
    try:
        tipo = TipoFila(tipo_str)
    except ValueError:
        raise ValueError(f"Tipo de fila inválido: {tipo_str}")

    return ConfiguracaoFila(
        tipo=tipo,
        max_size=data.get('max_size', -1),
        max_workers=data.get('max_workers', 4),
        timeout=data.get('timeout', 30.0),
        retry_delay=data.get('retry_delay', 1.0),
        max_retries=data.get('max_retries', 3),
        throttle_rate=data.get('throttle_rate', 0),
        batch_size=data.get('batch_size', 1),
        backoff_multiplier=data.get('backoff_multiplier', 2.0)
    )

# ============================================================
# CLASSE MOTOR API
# ============================================================

class MotorAPI:
    def __init__(self, modo: str = 'auto', nome: str = 'MotorAPI'):
        self.motor = MotorParallel(modo=modo, nome=nome)
        self._executor = ThreadPoolExecutor(max_workers=10)

    def submit_task(self, bloco_data: Dict, fila_id: Optional[int] = None,
                    prioridade: int = 5, deadline: Optional[float] = None) -> int:
        bloco = bloco_from_json(bloco_data)
        return self.motor.submit(bloco, fila_id, prioridade, deadline)

    def await_result(self, tarefa_id: int, timeout: Optional[float] = None) -> Any:
        return self.motor.aguardar(tarefa_id, timeout)

    def get_result(self, tarefa_id: int) -> Any:
        return self.motor.gerenciador_filas.obter_resultado(tarefa_id)

    def get_status(self) -> Dict:
        return self.motor.status_filas()

    def get_info(self) -> Dict:
        return self.motor.get_info()

    def create_queue(self, nome: str, config_data: Dict) -> int:
        config = configuracao_fila_from_json(config_data)
        return self.motor.criar_fila(nome, config)

    def execute_block(self, bloco_data: Dict) -> List[Any]:
        bloco = bloco_from_json(bloco_data)
        return self.motor.executar(bloco)

    def list_functions(self) -> List[str]:
        return list_functions()
    
    def get_function_details(self, nome: str) -> Optional[Dict]:
        return get_function_details(nome)

    def register_new_function(self, nome: str, codigo: str, persistir: bool = True) -> Dict:
        """Registra uma nova função dinamicamente"""
        try:
            namespace = {}
            exec(codigo, namespace)
            
            if nome not in namespace:
                raise ValueError(f"Função '{nome}' não definida no código")
            
            func = namespace[nome]
            if not callable(func):
                raise ValueError(f"'{nome}' não é uma função")
            
            register_function(nome, func)
            
            if persistir:
                salvar_funcao_persistida(nome, codigo)
            
            return {
                'status': 'sucesso',
                'mensagem': f'Função "{nome}" registrada com sucesso!',
                'total': len(_FUNCTION_REGISTRY)
            }
            
        except Exception as e:
            return {
                'status': 'erro',
                'mensagem': str(e)
            }

    def unregister_function(self, nome: str) -> Dict:
        """Remove uma função registrada"""
        if nome in _FUNCTION_REGISTRY:
            del _FUNCTION_REGISTRY[nome]
            remover_funcao_persistida(nome)
            return {
                'status': 'sucesso',
                'mensagem': f'Função "{nome}" removida!',
                'total': len(_FUNCTION_REGISTRY)
            }
        else:
            return {
                'status': 'erro',
                'mensagem': f'Função "{nome}" não encontrada'
            }

# ============================================================
# APLICAÇÃO QUART
# ============================================================

app = Quart(__name__)
app = cors(app, allow_origin="*")

# Carrega funções persistidas
carregar_funcoes_persistidas()

motor_api = MotorAPI(modo='auto', nome='MotorAPIServer')

# Helper para rodar funções síncronas
async def run_sync(func, *args, **kwargs):
    """Executa função síncrona em thread separada"""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(motor_api._executor, func, *args, **kwargs)

# ============================================================
# ROTAS
# ============================================================

@app.route('/', methods=['GET'])
async def home():
    info = await run_sync(motor_api.get_info)
    functions = await run_sync(motor_api.list_functions)
    return jsonify({
        'nome': 'Motor API Server',
        'versao': '2.0.2',
        'status': 'online',
        'funcoes_total': len(functions),
        'info': info
    })

@app.route('/info', methods=['GET'])
async def info():
    return jsonify(await run_sync(motor_api.get_info))

@app.route('/functions', methods=['GET'])
async def list_functions():
    functions = await run_sync(motor_api.list_functions)
    return jsonify({
        'total': len(functions),
        'functions': functions
    })

@app.route('/functions/detalhes', methods=['GET'])
async def list_functions_detalhes():
    functions = await run_sync(motor_api.list_functions)
    detalhes = {}
    for nome in functions:
        detalhes[nome] = await run_sync(motor_api.get_function_details, nome)
    return jsonify({
        'total': len(detalhes),
        'detalhes': detalhes
    })

@app.route('/functions/<nome>', methods=['GET'])
async def get_function_details_route(nome: str):
    detalhes = await run_sync(motor_api.get_function_details, nome)
    if detalhes:
        return jsonify(detalhes)
    return jsonify({'erro': f'Função "{nome}" não encontrada'}), 404

@app.route('/register_function', methods=['POST'])
async def register_function_endpoint():
    """
    Registra uma nova função dinamicamente
    Corpo JSON: 
    {
        "nome": "minha_funcao",
        "codigo": "def minha_funcao(x): return x * 2",
        "persistir": true
    }
    """
    data = await request.get_json()
    if not data:
        return jsonify({'erro': 'JSON inválido'}), 400
    
    nome = data.get('nome')
    codigo = data.get('codigo')
    persistir = data.get('persistir', True)
    
    if not nome or not codigo:
        return jsonify({'erro': 'Campos "nome" e "codigo" são obrigatórios'}), 400
    
    try:
        # Executa o registro em thread separada
        resultado = await run_sync(
            motor_api.register_new_function, 
            nome, 
            codigo, 
            persistir
        )
        
        # Verifica o resultado
        if resultado.get('status') == 'sucesso':
            functions = await run_sync(motor_api.list_functions)
            return jsonify({
                'mensagem': resultado['mensagem'],
                'total': resultado['total'],
                'functions': functions
            })
        else:
            return jsonify({'erro': resultado.get('mensagem', 'Erro desconhecido')}), 400
            
    except Exception as e:
        return jsonify({'erro': str(e)}), 400

@app.route('/unregister_function/<nome>', methods=['DELETE'])
async def unregister_function_endpoint(nome: str):
    """Remove uma função registrada"""
    try:
        resultado = await run_sync(motor_api.unregister_function, nome)
        
        if resultado.get('status') == 'sucesso':
            functions = await run_sync(motor_api.list_functions)
            return jsonify({
                'mensagem': resultado['mensagem'],
                'total': resultado['total'],
                'functions': functions
            })
        else:
            return jsonify({'erro': resultado.get('mensagem', 'Erro desconhecido')}), 404
            
    except Exception as e:
        return jsonify({'erro': str(e)}), 400

@app.route('/submit', methods=['POST'])
async def submit():
    """Submete uma nova tarefa"""
    data = await request.get_json()
    if not data:
        return jsonify({'erro': 'JSON inválido'}), 400

    bloco_data = data.get('bloco')
    if not bloco_data:
        return jsonify({'erro': 'Campo "bloco" é obrigatório'}), 400

    fila_id = data.get('fila_id')
    prioridade = data.get('prioridade', 5)
    deadline = data.get('deadline')

    try:
        tarefa_id = await run_sync(
            motor_api.submit_task,
            bloco_data, fila_id, prioridade, deadline
        )
        return jsonify({'tarefa_id': tarefa_id})
    except ValueError as e:
        return jsonify({'erro': str(e)}), 400
    except Exception as e:
        return jsonify({'erro': str(e)}), 500

@app.route('/await/<int:tarefa_id>', methods=['GET'])
async def await_task(tarefa_id: int):
    timeout = request.args.get('timeout', type=float)
    try:
        resultado = await run_sync(motor_api.await_result, tarefa_id, timeout)
        return jsonify({'resultado': resultado})
    except TaskTimeoutError as e:
        return jsonify({'erro': str(e), 'status': 'timeout'}), 408
    except TaskFailedError as e:
        return jsonify({'erro': str(e), 'status': 'falha'}), 500
    except TaskCanceledError as e:
        return jsonify({'erro': str(e), 'status': 'cancelado'}), 410
    except Exception as e:
        return jsonify({'erro': str(e)}), 400

@app.route('/result/<int:tarefa_id>', methods=['GET'])
async def get_result(tarefa_id: int):
    resultado = await run_sync(motor_api.get_result, tarefa_id)
    if resultado is None:
        return jsonify({'disponivel': False, 'mensagem': 'Resultado não disponível'})
    return jsonify({'disponivel': True, 'resultado': resultado})

@app.route('/status', methods=['GET'])
async def status():
    status_data = await run_sync(motor_api.get_status)
    return jsonify(status_data)

@app.route('/create_fila', methods=['POST'])
async def create_queue():
    data = await request.get_json()
    if not data:
        return jsonify({'erro': 'JSON inválido'}), 400

    nome = data.get('nome')
    if not nome:
        return jsonify({'erro': 'Campo "nome" é obrigatório'}), 400

    config_data = data.get('config', {})
    try:
        fila_id = await run_sync(motor_api.create_queue, nome, config_data)
        return jsonify({'fila_id': fila_id})
    except Exception as e:
        return jsonify({'erro': str(e)}), 400

@app.route('/execute', methods=['POST'])
async def execute():
    data = await request.get_json()
    if not data:
        return jsonify({'erro': 'JSON inválido'}), 400

    bloco_data = data.get('bloco')
    if not bloco_data:
        return jsonify({'erro': 'Campo "bloco" é obrigatório'}), 400

    try:
        resultado = await run_sync(motor_api.execute_block, bloco_data)
        return jsonify({'resultado': resultado})
    except Exception as e:
        return jsonify({'erro': str(e)}), 400

# ============================================================
# PONTO DE ENTRADA
# ============================================================

def main():
    print("\n" + "=" * 70)
    print("🚀 MOTOR API SERVER - Versão 2.0.2")
    print("📦 COM REGISTRO DINÂMICO DE FUNÇÕES")
    print("📅 Iniciado em:", datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
    print("🌐 Acesse: http://localhost:5000")
    print("=" * 70)
    print("\n📋 ENDPOINTS DISPONÍVEIS:")
    print("   GET  /                      - Página inicial")
    print("   GET  /info                  - Informações do motor")
    print("   GET  /functions             - Lista funções registradas")
    print("   GET  /functions/detalhes    - Lista funções com detalhes")
    print("   GET  /functions/<nome>      - Detalhes de uma função")
    print("   POST /register_function     - Registrar nova função")
    print("   DELETE /unregister_function/<nome> - Remover função")
    print("   POST /submit                - Submeter tarefa")
    print("   GET  /await/<id>            - Aguardar resultado")
    print("   GET  /result/<id>           - Obter resultado (não bloqueante)")
    print("   GET  /status                - Status das filas")
    print("   POST /create_fila           - Criar nova fila")
    print("   POST /execute               - Executar bloco diretamente")
    print("\n" + "=" * 70)
    
    print(f"\n📚 Funções carregadas: {len(_FUNCTION_REGISTRY)}")
    for nome in list(_FUNCTION_REGISTRY.keys())[:10]:
        print(f"   • {nome}")
    if len(_FUNCTION_REGISTRY) > 10:
        print(f"   ... e mais {len(_FUNCTION_REGISTRY) - 10} funções")
    
    print("\n" + "=" * 70)
    print("✅ Servidor pronto!")
    print("=" * 70 + "\n")
    
    app.run(host='0.0.0.0', port=3333, debug=True)

if __name__ == '__main__':
    main()
