# MOTOR11 — ROKOS Motor Parallel

O **MOTOR11** é um motor de execução concorrente em Python, acompanhado por uma API HTTP/ASGI baseada em Quart. O componente central identifica blocos de trabalho e os executa de modo sequencial, parcialmente paralelo ou totalmente paralelo, conforme as características da carga.

> A camada de API oferece execução direta, tarefas assíncronas, filas, streaming de eventos e consulta de estado.

## Componentes

| Arquivo | Finalidade |
|---|---|
| `motor11.py` | Núcleo do MotorParallel e dos mecanismos de execução e filas. |
| `api_parallel.py` | API HTTP/ASGI baseada em Quart, com CORS, JSON e SSE. |
| `api_parallel_flask.py` | Implementação alternativa da camada de API. |
| `funcoes_registradas.json` | Registro de funções disponíveis para a API. |
| `ROKOS_MotorParallel_API_Documentation.md` | Referência completa de arquitetura, rotas e exemplos. |

## Requisitos

- Python 3.10 ou superior;
- dependências listadas em `requirements.txt`.

## Instalação

```bash
git clone https://github.com/RokoOfficial/MOTOR11.git
cd MOTOR11
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Execução da API ASGI

```bash
hypercorn api_parallel:app --bind 0.0.0.0:3333
```

Por padrão, o serviço estará acessível em `http://127.0.0.1:3333`.

## Teste rápido

Após iniciar a API, consulte o estado do serviço:

```bash
curl http://127.0.0.1:3333/health
```

A documentação detalhada contém exemplos para execução de blocos, submissão de tarefas, streaming SSE, registro de funções e gerenciamento de filas.

## Documentação

Consulte [ROKOS_MotorParallel_API_Documentation.md](ROKOS_MotorParallel_API_Documentation.md) para a especificação completa da API, contratos JSON e exemplos de integração.

## License

**MOTOR11 is licensed under the [Apache License, Version 2.0](LICENSE) (SPDX: `Apache-2.0`).** Copyright © 2026 **RokoOfficial**.

> You may use, reproduce, modify, and distribute this software under the conditions in the [LICENSE](LICENSE) file. Redistributions must include a copy of the license, preserve applicable copyright, patent, trademark, and attribution notices, and clearly mark modified files. The license includes an express patent grant, but does not grant trademark rights.

When redistributing MOTOR11 or derivative works, retain both the `LICENSE` and `NOTICE` files. The [NOTICE](NOTICE) file provides required project attribution and is informational; it does not modify the Apache License 2.0 terms.
