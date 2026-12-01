# Preentrega 7: API de producción y monitoreo activo

API FastAPI del orquestador del módulo 6: supervisor, investigador SQLite y analista de ventanas de tokens. La API encola las tareas en Redis y responde `202` con un `job_id`. El worker ejecuta el grafo sin ocupar el endpoint y guarda estados, resultados y checkpoints en Redis.

```mermaid
flowchart TD
  API[POST /tasks] --> Redis[Cola persistente Redis]
  Redis --> Worker
  Worker --> Supervisor
  Supervisor --> Investigador
  Investigador --> Supervisor
  Supervisor --> Analista
  Analista --> Supervisor
  Supervisor -->|análisis validado| DONE
  Supervisor -->|publicar informe| Aprobacion[HumanApproval: interrupt]
  Aprobacion -->|rechazo| REJECTED
  Aprobacion -->|POST approve: true| Publicar[Guardar informe en Redis]
  Publicar --> DONE
  Worker -->|excepción| FAILED
  Worker -. trazas .-> Phoenix
```

## Iniciar localmente

Python 3.12+, Redis estándar y Ollama. La configuración usada se probó en macOS con Redis 8.10; el checkpointer propio `AsyncRedisSaver` usa claves, hashes y conjuntos ordenados, sin exigir RedisJSON ni Redis Search. Guarda checkpoints completos, metadatos, parentesco y escrituras pendientes. La prueba de integración verifica una reanudación desde una instancia nueva de la API.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
mkdir -p .runtime/redis .runtime/phoenix
ollama pull llama3.1
```

Levantar estos procesos en terminales separadas desde el repositorio:

```bash
redis-server --bind 127.0.0.1 --port 6387 --dir "$PWD/.runtime/redis" --appendonly yes
```

```bash
ollama serve
```

```bash
PHOENIX_WORKING_DIR="$PWD/.runtime/phoenix" PHOENIX_HOST=127.0.0.1 PHOENIX_PORT=6007 phoenix serve
```

```bash
uvicorn app.main:app --host 127.0.0.1 --port 8007
```

API y documentación interactiva: `http://127.0.0.1:8007/docs`. Phoenix: `http://127.0.0.1:6007`. El encabezado `X-API-Key` usa `API_TOKEN`; `local-demo` es solo la clave del entorno local y debe cambiarse si se despliega.

## Cinco peticiones concurrentes y monitoreo

Antes de ejecutar la carga, en Phoenix → Settings → Models, agregar el modelo `Llama 3.1 local`, patrón `^llama3\.1(:latest)?$`, con entrada y salida a **USD 0 por millón de tokens**. Corresponde al costo de API de la inferencia local, sin incluir electricidad ni hardware. Phoenix calcula el costo de cada traza a partir de los tokens reales y esa tarifa.

```bash
python scripts/load_test.py
```

El script usa `asyncio.gather` para enviar cinco solicitudes, consulta sus estados y guarda `load_results.json`. `WORKERS=1` limita las inferencias simultáneas para el modelo local; las cinco peticiones HTTP se aceptan concurrentemente y su trabajo queda encolado.

En el proyecto `preentrega7-revision-carga5`, revisar las trazas del worker, los nodos, las herramientas y los spans LLM. El panel Metrics muestra la latencia p95; la tabla de trazas muestra el costo por ejecución. Las capturas de esa corrida están en `screenshots/`. Se instrumenta el trabajo completo, sin incluir las consultas HTTP de estado en ese proyecto. El p95 de Phoenix corresponde a la ejecución del trabajo, no al tiempo de aceptación HTTP ni a la espera previa en la cola.

La corrida incluida completó 5/5 tareas, aceptó las cinco peticiones en menos de 0,05 segundos y registró una latencia p95 de 84,00 segundos, con costo de API USD 0 por ejecución.

En la traza de ejemplo de 61 segundos, las dos llamadas del supervisor concentran 867 tokens y unos 37,5 segundos; el investigador usa 218 tokens y el analista 471. Las herramientas de consulta y cálculo duran milisegundos: la mayor parte de la latencia se concentra en la inferencia local.

## Aprobación humana

`action="publish_report"` identifica una operación con efecto secundario: publicar el informe en Redis. El grafo calcula el resultado y se detiene obligatoriamente antes de publicar. No se crea el informe hasta recibir una aprobación externa; el checkpoint permite esperar incluso si se reinicia la API.

```bash
curl -X POST http://127.0.0.1:8007/tasks \
  -H 'X-API-Key: local-demo' -H 'Content-Type: application/json' \
  -d '{"request":"Investigar chunking: 2000 tokens, fragmentos de 500 y solapamiento 50","action":"publish_report"}'
```

Consultar `GET /tasks/{job_id}` hasta `WAITING_APPROVAL`. Luego:

```bash
curl -X POST http://127.0.0.1:8007/tasks/JOB_ID/approve \
  -H 'X-API-Key: local-demo' -H 'Content-Type: application/json' \
  -d '{"approved":true}'
```

`false` deja el trabajo en `REJECTED` y no publica. `GET /tasks/{job_id}/report` devuelve el informe únicamente después de aprobar. Los errores del worker quedan en `FAILED` con su motivo.

`python scripts/hitl_demo.py` reproduce la pausa y el envío de aprobación externa. `hitl_result.json` contiene la prueba real: estado de espera, informe ausente antes de aprobar y publicación posterior.

## Pruebas y recuperación

```bash
TRACING_ENABLED=false pytest -q
```

Las pruebas usan Redis real y un modelo controlado para comprobar encolado, persistencia de checkpoints, reinicio durante la pausa, aprobación, rechazo, errores y validación HTTP. `load_results.json` y las capturas corresponden a inferencias reales de Ollama.

Al reiniciar una única instancia de la API, las tareas que estaban en `processing` vuelven a la cola y retoman su checkpoint. Las que esperan aprobación conservan ese estado. Se usa una sola instancia del servicio; `WORKERS` controla la concurrencia interna.

## Docker Compose opcional

`docker compose up --build` levanta Redis, Phoenix y la API. Ollama debe estar ejecutándose en el host y accesible desde Docker mediante `host.docker.internal`. La ejecución verificada de esta entrega es la local indicada arriba.

## Evidencia por requisito

| Requisito | Implementación | Comprobación |
| --- | --- | --- |
| API asíncrona y cola | `app/main.py`, `app/storage.py`, `app/worker.py` | `scripts/load_test.py`: cinco POST concurrentes y cinco resultados en `load_results.json` |
| Estado y checkpoints Redis | `app/checkpoints.py`, `app/storage.py` | `tests/test_api.py`: aprobación después de reiniciar la API |
| Trazas por nodo | `app/observability.py`, `app/worker.py` | `screenshots/08-revision-traza-agentes.png` |
| Costos de las cinco ejecuciones | Tokens reales y tarifa local configurada en Phoenix | `screenshots/05-revision-modelo-local.png`, `screenshots/06-revision-cinco-costos.png` |
| Latencia p95 | Métricas del proyecto de carga en Phoenix | `screenshots/07-revision-latencia-p95.png` |
| Aprobación externa antes de publicar | `app/hitl.py`, `POST /tasks/{job_id}/approve` | `scripts/hitl_demo.py`, `hitl_result.json`; pruebas de aprobación y rechazo |
| Errores del worker | `app/worker.py` actualiza `FAILED` | `test_worker_failure_and_endpoint_validation` |

Las capturas 05–08 y los resultados JSON corresponden a la revisión del 1 de diciembre; las capturas 01–04 conservan la corrida original del 19 de noviembre. Las pruebas automatizadas usan un modelo controlado y Redis real; no reemplazan esa corrida con el modelo local.
