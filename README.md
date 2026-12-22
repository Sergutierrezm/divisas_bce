# 💶 divisas_bce — Pipeline ETL Medallion y API de Divisas del BCE

**Un pipeline de Ingeniería de Datos idempotente basado en Arquitectura Medallion (`Bronze`, `Silver`, `Gold`) y capa operativa (`Ops`) que extrae tipos de cambio oficiales del Banco Central Europeo, aplica controles de Data Quality, los persiste en PostgreSQL 18 sobre Docker con auto-reparación histórica y los expone mediante un microservicio de solo lectura en FastAPI. Diseñado como laboratorio local previo a su migración a Azure Databricks (DP-750).**

![Arquitectura Medallion v3.1.0](docs/architecture-medallionv3.1.jpeg)

---

## 🛑 El problema
Consultar tipos de cambio manualmente o sobrescribir una única tabla plana cada día impide construir un histórico fiable para análisis financiero. Además, el Banco Central Europeo no publica cotizaciones los fines de semana ni festivos: un script ingenuo que inserta datos sin control acaba duplicando cierres del viernes, rompiendo la integridad histórica y mezclando datos crudos con métricas de negocio. Por otro lado, redondear demasiado pronto distorsiona los porcentajes de variación, y exponer la base de datos directamente acopla el almacenamiento con la lectura. Necesitábamos una arquitectura desacoplada (Batch + Serving), 100% idempotente, observable, reproducible en Docker y preparada para escalar a un entorno Lakehouse en la nube sin reescribir la lógica de negocio.

## ✨ Qué hace
1. **Capa Bronze (Ingesta Cruda y Replayability):** Conecta a la API de Frankfurter (`api.frankfurter.dev/v1`, datos oficiales del BCE), descarga las 29 divisas disponibles sin filtros ni redondeos y las almacena en `bronze.tipos_cambio_raw` con marca de tiempo de ingesta (`fecha_ingesta`). Permite reprocesar Silver y Gold sin volver a consultar la API externa mediante `--reprocesar`.
2. **Ventana Móvil de Auto-reparación (Backfill):** Cada ejecución audita por defecto los últimos 30 días naturales (configurable vía `--dias`), detecta automáticamente días hábiles faltantes en PostgreSQL y rellena huecos sin intervención manual.
3. **Capa Silver (Limpieza, Precisión Real y Data Quality):** Conserva las **29 divisas del BCE** normalizando códigos ISO, forzando tipado estricto (`NUMERIC(12, 6)`, `DATE`) con **6 decimales** para no distorsionar cálculos financieros y pasando por un módulo dedicado de Data Quality (`calidad.py`) que descarta registros imposibles (tasas ≤ 0, códigos ISO inválidos, fechas futuras) y registra alertas ante anomalías estadísticas (saltos diarios > 15%) sin borrar datos legítimos en silencio.
4. **Capa Gold (Métricas Financieras de Negocio):** Filtra las 4 divisas estratégicas (`USD`, `GBP`, `JPY`, `CHF`) sobre el histórico consolidado de Silver y calcula **variación diaria porcentual (`variacion_diaria_pct`)**, **medias móviles (`media_movil_7d`, `media_movil_30d`)** y **volatilidad a 30 sesiones (`volatilidad_30d`)** sobre los 6 decimales reales antes del redondeo estándar FX (`NUMERIC(12, 4)`).
5. **Capa Operativa y Observabilidad (`ops.etl_runs`):** Registra de forma garantizada (`try/except/finally`) cada ejecución del pipeline en `ops.etl_runs` (modo, ventana, timestamps UTC, duración, filas por capa, descartes y anomalías de DQ, estado `SUCCESS`/`FAILED` y traza de error), complementado con logging estructurado centralizado (`src/logger.py`).
6. **Idempotencia Atómica (UPSERT):** Utiliza claves primarias compuestas `(fecha_actualizacion, moneda_destino)` junto a `INSERT ... ON CONFLICT DO UPDATE` en las capas Medallion, replicando el comportamiento de `MERGE INTO` en Delta Lake.
7. **Capa de Serving (`src/api/app.py`):** Microservicio **FastAPI** de solo lectura que consume exclusivamente desde `gold.resumen_divisas` y `ops.etl_runs`, validando contratos con Pydantic y exponiendo documentación interactiva en Swagger (`/docs`).

## 🏗️ Estructura y arquitectura
El proyecto separa el procesamiento *batch*, la calidad de datos, la capa de consumo y la infraestructura containerizada, con una organización pensada para mapear 1 a 1 con **Azure Databricks**:

```text
cambio_divisa_bce/
├── docs/                  # Diagramas de evolución de arquitectura (v1, v2, v3)
├── sql/
│   └── init_medallion.sql # DDL explícito de esquemas y tablas (bronze, silver, gold, ops)
├── src/
│   ├── database.py        # Motor SQLAlchemy compartido (Batch + Serving)
│   ├── logger.py          # Logging estructurado centralizado
│   ├── etl/
│   │   ├── extractor.py   # Extracción API Frankfurter (latest + rango histórico)
│   │   ├── procesador.py  # Transformaciones vectorizadas Silver (6 dec.) y métricas Gold
│   │   ├── calidad.py     # Reglas de Data Quality (bloqueantes y alertas estadísticas)
│   │   └── loader.py      # Auditoría de fechas, replay Bronze, UPSERT y ops.etl_runs
│   └── api/
│       └── app.py         # Microservicio FastAPI de solo lectura sobre Gold y Ops
├── tests/
│   ├── test_api.py        # Tests de endpoints Gold y /ops/runs (TestClient + monkeypatch)
│   ├── test_calidad.py    # Tests unitarios de reglas de Data Quality y anomalías
│   └── test_procesador.py # Tests unitarios de Silver (6 dec.) y ventanas móviles Gold
├── docker-compose.yml     # PostgreSQL 18 containerizado con auto-inicialización DDL
├── main.py                # Orquestador CLI (--dias / --reprocesar) con auditoría ops
├── pyproject.toml         # Configuración de pytest
└── requirements.txt
```

- **Orquestación (`main.py`):** Ejecución secuencial de las capas con soporte CLI (`argparse`) para ventana móvil configurable (`--dias`) y reprocesamiento determinista desde Bronze (`--reprocesar`), simulando un *Databricks Job* con auditoría de ejecuciones.
- **Extracción (`src/etl/extractor.py`):** Python con `requests` y `pandas` consumiendo los endpoints `/latest` y de rango histórico de `api.frankfurter.dev/v1`.
- **Transformación y Calidad (`src/etl/procesador.py`, `src/etl/calidad.py`):** Operaciones vectorizadas de Pandas (`groupby`, `pct_change`, `rolling`) y validaciones de calidad separadas, pensadas para traducirse directamente a **PySpark DataFrames** y **Lakeflow Expectations**.
- **Carga, Auditoría e Infraestructura (`src/etl/loader.py`, `src/database.py`, `src/logger.py`):** **SQLAlchemy** + `psycopg2` con conexión desacoplada, auditoría de fechas, sentencias `UPSERT` parametrizadas, conversión explícita de `NaN` a `NULL`, trazabilidad en `ops.etl_runs` y logging estructurado.
- **Capa de Serving (`src/api/app.py`):** **FastAPI** + **Uvicorn** + **Pydantic** reutilizando el motor de base de datos en modo solo lectura sobre `gold.resumen_divisas` y `ops.etl_runs`.
- **Testing (`tests/`):** Suite automatizada de **18 tests** con **`pytest`**, `TestClient` (`httpx`) y `monkeypatch` que valida transformaciones Silver/Gold, reglas de Data Quality y contratos HTTP en memoria sin depender de PostgreSQL.
- **Base de Datos (`docker-compose.yml`, `sql/init_medallion.sql`):** **PostgreSQL 18** (`postgres:18-alpine`) con volumen persistente, `healthcheck` e inicialización automática de los cuatro esquemas (`bronze`, `silver`, `gold`, `ops`).

## 🚀 Cómo probarlo

### 1. Variables de Entorno (`.env`)
Crea un archivo `.env` en la raíz del proyecto a partir de `.env.example`:
```env
DB_USER=sergio_app
DB_PASSWORD=TuContraseñaSegura
DB_HOST=localhost
DB_PORT=5432
DB_NAME=divisas_bce
```

### 2. Levantar PostgreSQL 18 con Docker
Al arrancar por primera vez, el contenedor ejecuta automáticamente `sql/init_medallion.sql` y crea los esquemas `bronze`, `silver`, `gold` y `ops`:
```bash
docker compose up -d
docker compose ps
```
*(Si prefieres usar una instancia local de PostgreSQL sin Docker, inicializa el esquema manualmente con `psql -d divisas_bce -U sergio_app -f sql/init_medallion.sql`.)*

### 3. Instalación y Ejecución del Pipeline ETL
```bash
# Crear entorno virtual e instalar dependencias
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Ejecutar el pipeline con ventana móvil de auto-reparación (30 días por defecto)
python main.py

# Cargar una ventana más amplia (recomendado >= 60 días la primera vez para poblar MA30 y volatilidad)
python main.py --dias 60

# Reprocesar Silver y Gold directamente desde Bronze sin llamar a la API externa
python main.py --reprocesar
```

### 4. Levantar la API de Serving (FastAPI)
```bash
uvicorn src.api.app:app --reload
```

Una vez arrancada, abre la documentación interactiva en **`http://127.0.0.1:8000/docs`**.

| Método | Endpoint | Descripción |
| :--- | :--- | :--- |
| `GET` | `/health` | Comprueba el estado del servicio y la conexión con PostgreSQL (`SELECT 1`). |
| `GET` | `/divisas/latest` | Última cotización y métricas financieras (`variacion_diaria_pct`, `media_movil_7d`, `media_movil_30d`, `volatilidad_30d`) de las 4 divisas en Gold. |
| `GET` | `/divisas/{moneda}/historico?dias=30` | Serie temporal cronológica con métricas Gold para una divisa (`USD`, `GBP`, `JPY`, `CHF`), con `dias` entre 1 y 365. |
| `GET` | `/ops/runs?limite=10` | Historial de auditoría de ejecuciones del pipeline desde `ops.etl_runs` (estado, duración, conteos por capa y métricas de Data Quality). |

### 5. Ejecutar los Tests (`pytest`)
```bash
python -m pytest -v
```

## 🧠 Aprendizajes
- **Idempotencia real en Base de Datos (`UPSERT` vs `SELECT COUNT`):** Pasar de comprobaciones manuales en Python a claves primarias compuestas con `ON CONFLICT DO UPDATE` blinda los datos ante ejecuciones repetidas o fines de semana sin publicación del BCE, aplicando la misma lógica que `MERGE INTO` en Delta Lake.
- **Precisión numérica en Silver vs. redondeo prematuro:** Redondear a 2 decimales en Silver provocaba falsos `0.00%` en variaciones diarias de divisas con movimientos finos (`GBP`, `CHF`). Conservar las 29 divisas a **6 decimales** en Silver y redondear solo al presentar Gold elimina esa distorsión de raíz.
- **Ventanas móviles honestas (`min_periods`) y replayability desde Bronze:** Exigir 7 y 30 sesiones reales para medias móviles y volatilidad evita inventar métricas con histórico incompleto; contar con el histórico crudo en Bronze permitió recalcular Silver y Gold en menos de 1 segundo (`--reprocesar`) al cambiar las reglas de negocio.
- **Data Quality en dos niveles (descartes vs. alertas):** Separar datos imposibles (tasas ≤ 0, ISO corrupto, fechas futuras) de anomalías estadísticas (saltos > 15%) protege la integridad de Silver sin eliminar eventos reales de mercado en silencio.
- **Observabilidad garantizada (`ops.etl_runs` + `/ops/runs`):** Registrar cada ejecución en `RUNNING` y cerrarla siempre en un bloque `try/finally` evita ejecuciones huérfanas ante fallos externos, y exponer `ops.etl_runs` vía FastAPI permite monitorizar la salud del pipeline sin acceder a la base de datos.
- **Ventana móvil auto-reparable frente a backfill manual:** Auditar los últimos 30 días en cada ejecución combina actualización diaria y recuperación automática ante días sin ejecución en un único flujo idempotente (< 1 s).
- **La trampa de `NaN` vs `NULL` entre Pandas y PostgreSQL:** Interceptar los `NaN` de Pandas (primeras variaciones y ventanas incompletas) y convertirlos a `None` (`NULL`) garantiza una serialización JSON limpia en FastAPI.
- **Reproducibilidad y testing desacoplado:** Aislar PostgreSQL 18 con `docker-compose.yml` (inicializando el DDL automáticamente) y cubrir la lógica con 18 tests en memoria (`TestClient` + `monkeypatch`) permite levantar y validar el proyecto completo en segundos.
- **Preparación DP-750:** Estructurar esquemas independientes (`bronze`, `silver`, `gold`, `ops`), versionar el DDL, separar reglas de calidad y diseñar transformaciones vectorizadas en local sienta las bases exactas para migrar el flujo a **Unity Catalog**, **PySpark** y **Lakeflow Declarative Pipelines** en Azure Databricks.

## 🗺️ Próximos pasos (Roadmap)
- [x] **v1.0.0 (MVP):** Script ETL básico con carga incremental en tabla única (`public.tipos_cambio_bce`).
- [x] **v2.0.0 (Medallion):** Refactorización a arquitectura de 3 capas (`bronze`, `silver`, `gold`), DDL estricto, `UPSERT` atómico y cálculo de variación diaria.
- [x] **v3.0.0 (Backfill, Serving API, Testing & Modularización):** Ventana móvil de 30 días con auto-reparación, migración a `api.frankfurter.dev/v1`, microservicio **FastAPI** sobre `gold.resumen_divisas`, suite con **`pytest`** y estructura modular (`src/`, `sql/`, `pyproject.toml`).
- [x] **v3.1.0 (Calidad, Métricas, Observabilidad y Docker):** Silver con 29 divisas a 6 decimales, métricas financieras en Gold (`MA7`, `MA30`, volatilidad 30d), modo `--reprocesar`, módulo de Data Quality (`calidad.py`), logging estructurado, auditoría en `ops.etl_runs`, endpoint `/ops/runs`, **18 tests** en verde y PostgreSQL 18 en Docker (`docker-compose.yml`).
- [ ] **v4.0.0 (Cloud Lakehouse - DP-750):** Migración a **Azure Databricks** (Unity Catalog Volumes y tablas Delta con `MERGE INTO`, PySpark / Lakeflow Declarative Pipelines con Expectations de Data Quality y orquestación mediante Databricks Jobs).