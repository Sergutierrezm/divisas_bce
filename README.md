# 💶 divisas_bce — Pipeline ETL Medallion y API de Divisas del BCE

**Un pipeline de Ingeniería de Datos idempotente basado en Arquitectura Medallion (Bronze, Silver, Gold) que extrae tipos de cambio oficiales del Banco Central Europeo, los persiste en PostgreSQL con auto-reparación histórica y los expone mediante un microservicio de solo lectura en FastAPI, diseñado como laboratorio local previo a su migración a Azure Databricks (DP-750).**

![Arquitectura Medallion v3.0.0](docs/architecture-medallionv3.jpeg)

---

## 🛑 El problema
Consultar tipos de cambio manualmente o sobrescribir una única tabla plana cada día impide construir un histórico fiable para análisis financiero. Además, el Banco Central Europeo no publica cotizaciones los fines de semana ni festivos: un script ingenuo que inserta datos sin control acaba duplicando cierres del viernes, rompiendo la integridad histórica y mezclando datos crudos con métricas de negocio. Por otro lado, exponer la base de datos directamente a consumidores finales acopla el almacenamiento con la lectura y obliga a recalcular métricas en cada consulta. Necesitábamos una arquitectura desacoplada (Batch + Serving), 100% idempotente, testeada y preparada para escalar a un entorno Lakehouse en la nube sin reescribir la lógica de negocio.

## ✨ Qué hace
1. **Capa Bronze (Ingesta Cruda):** Conecta a la API de Frankfurter (`api.frankfurter.dev/v1`, datos oficiales del BCE), descarga las 29 divisas disponibles sin filtros ni redondeos y las almacena en `bronze.tipos_cambio_raw` con marca de tiempo de ingesta (`fecha_ingesta`).
2. **Ventana Móvil de Auto-reparación (Backfill):** Cada ejecución audita los últimos 30 días (configurable vía `--dias`), detecta automáticamente días hábiles faltantes en PostgreSQL y rellena huecos sin intervención manual.
3. **Capa Silver (Limpieza y Curado):** Filtra las divisas estratégicas (`USD`, `GBP`, `JPY`, `CHF`), aplica tipado estricto (`NUMERIC`, `DATE`) y redondeo a 2 decimales antes de cargarlas en `silver.tipos_cambio_limpio`.
4. **Capa Gold (Métricas de Negocio):** Lee el histórico consolidado de Silver y calcula la **variación diaria porcentual (`variacion_diaria_pct`)** por divisa mediante operaciones vectorizadas en Pandas, dejando `gold.resumen_divisas` lista para consumo analítico o APIs REST.
5. **Idempotencia Atómica (UPSERT):** Utiliza claves primarias compuestas `(fecha_actualizacion, moneda_destino)` junto a `INSERT ... ON CONFLICT DO UPDATE` en las tres capas, replicando el comportamiento de `MERGE INTO` en Delta Lake.
6. **Capa de Serving (`api.py`):** Microservicio **FastAPI** de solo lectura que consume exclusivamente desde `gold.resumen_divisas`, validando parámetros con Pydantic y exponiendo documentación interactiva en Swagger (`/docs`).

## 🏗️ Cómo lo construí
El proyecto separa el procesamiento *batch* de la capa de consumo en local, con una estructura modular pensada para mapear 1 a 1 con **Azure Databricks**:

- **Orquestación (`main.py`):** Ejecución secuencial de las 3 capas con soporte CLI (`argparse`) para ventana móvil configurable (simulando un *Databricks Workflow* de tareas encadenadas).
- **Extracción (`extractor_api.py`):** Python con `requests` y `pandas` consumiendo los endpoints `/latest` y de rango histórico de `api.frankfurter.dev/v1`.
- **Transformación (`procesador.py`):** Operaciones vectorizadas de Pandas (`groupby`, `pct_change`, filtrado) pensadas para traducirse directamente a **PySpark DataFrames**.
- **Carga (`loader.py`):** **SQLAlchemy** + `psycopg2` ejecutando auditoría de fechas, sentencias `UPSERT` parametrizadas y conversión explícita de `NaN` a `NULL`.
- **Capa de Serving (`api.py`):** **FastAPI** + **Uvicorn** + **Pydantic** reutilizando un único *pool* de conexiones SQLAlchemy de solo lectura sobre la capa Gold.
- **Calidad y Testing (`tests/`):** Suite automatizada con **`pytest`**, `TestClient` (`httpx`) y `monkeypatch` que valida las transformaciones Silver/Gold y los contratos HTTP de la API en memoria, sin depender de PostgreSQL.
- **Base de Datos:** **PostgreSQL 18** (Homebrew en macOS) organizado en tres esquemas independientes (`bronze`, `silver`, `gold`) con DDL explícito y gestión de credenciales vía `.env`.

## 🚀 Cómo probarlo

### 1. Variables de Entorno (`.env`)
Crea un archivo `.env` en la raíz del proyecto (puedes usar `.env.example` como plantilla):
```env
DB_USER=sergio_app
DB_PASSWORD=TuContraseñaSegura
DB_HOST=localhost
DB_PORT=5432
DB_NAME=divisas_bce
```

### 2. Inicializar Esquemas y Tablas en PostgreSQL
Conéctate a tu base de datos (`psql -d divisas_bce -U sergio_app`) y crea la estructura Medallion:
```sql
CREATE SCHEMA IF NOT EXISTS bronze AUTHORIZATION sergio_app;
CREATE SCHEMA IF NOT EXISTS silver AUTHORIZATION sergio_app;
CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION sergio_app;

CREATE TABLE IF NOT EXISTS bronze.tipos_cambio_raw (
    fecha_actualizacion DATE NOT NULL,
    moneda_base VARCHAR(3) NOT NULL,
    moneda_destino VARCHAR(3) NOT NULL,
    tasa_cambio NUMERIC(12, 6) NOT NULL,
    fecha_ingesta TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (fecha_actualizacion, moneda_destino)
);

CREATE TABLE IF NOT EXISTS silver.tipos_cambio_limpio (
    fecha_actualizacion DATE NOT NULL,
    moneda_base VARCHAR(3) NOT NULL,
    moneda_destino VARCHAR(3) NOT NULL,
    tasa_cambio NUMERIC(10, 2) NOT NULL,
    PRIMARY KEY (fecha_actualizacion, moneda_destino)
);

CREATE TABLE IF NOT EXISTS gold.resumen_divisas (
    fecha_actualizacion DATE NOT NULL,
    moneda_base VARCHAR(3) NOT NULL,
    moneda_destino VARCHAR(3) NOT NULL,
    tasa_cambio NUMERIC(10, 2) NOT NULL,
    variacion_diaria_pct NUMERIC(6, 2),
    PRIMARY KEY (fecha_actualizacion, moneda_destino)
);
```

### 3. Instalación y Ejecución del Pipeline ETL
```bash
# Crear entorno virtual e instalar dependencias
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Ejecutar el pipeline completo con ventana móvil de 30 días (por defecto)
python main.py

# Opcional: indicar una ventana histórica personalizada (ej. 60 días)
python main.py --dias 60
```

### 4. Levantar la API de Serving (FastAPI)
```bash
uvicorn api:app --reload
```

Una vez arrancada, abre la documentación interactiva en **`http://127.0.0.1:8000/docs`**.

| Método | Endpoint | Descripción |
| :--- | :--- | :--- |
| `GET` | `/health` | Comprueba el estado del servicio y la conexión con PostgreSQL (`SELECT 1`). |
| `GET` | `/divisas/latest` | Devuelve la última cotización y variación diaria de las 4 divisas en Gold. |
| `GET` | `/divisas/{moneda}/historico?dias=30` | Serie temporal cronológica para una divisa (`USD`, `GBP`, `JPY`, `CHF`), con `dias` entre 1 y 365. |

### 5. Ejecutar los Tests (`pytest`)
```bash
python -m pytest -v
```

## 🧠 Aprendizajes
- **Idempotencia real en Base de Datos (`UPSERT` vs `SELECT COUNT`):** Pasar de comprobaciones manuales en Python a claves primarias compuestas con `ON CONFLICT DO UPDATE` blinda los datos ante ejecuciones repetidas o fines de semana sin publicación del BCE, aplicando la misma lógica que `MERGE INTO` en Delta Lake.
- **Ventana móvil auto-reparable frente a backfill manual:** Auditar los últimos 30 días en cada ejecución combina actualización diaria y recuperación automática ante días sin ejecución en un único flujo idempotente.
- **Separación Batch (ETL) vs. Serving (API):** Hacer que FastAPI lea exclusivamente de `gold.resumen_divisas` evita recalcular métricas en cada petición HTTP, protege la base de datos y mantiene el servicio disponible incluso si la API externa del BCE sufre caídas.
- **La trampa de `NaN` vs `NULL` entre Pandas y PostgreSQL:** Al calcular variaciones diarias en el primer registro histórico, Pandas genera `NaN` y PostgreSQL lo acepta en columnas `NUMERIC`. Interceptarlo y convertirlo a `None` (`NULL`) garantiza una serialización JSON limpia en FastAPI.
- **Testing desacoplado de infraestructura:** Aislar la suite de FastAPI con `TestClient` y `monkeypatch` sobre el motor de base de datos permite validar contratos JSON y códigos de error (`200`, `404`, `422`, `503`) en ~1 segundo, dejando el proyecto listo para CI/CD.
- **Preparación DP-750:** Estructurar esquemas independientes, definir DDL explícito y diseñar transformaciones vectorizadas en local sienta las bases exactas para migrar el flujo a **Unity Catalog**, **PySpark** y **Lakeflow / Delta Live Tables** en Azure Databricks.

## 🗺️ Próximos pasos (Roadmap)
- [x] **v1.0.0 (MVP):** Script ETL básico con carga incremental en tabla única (`public.tipos_cambio_bce`).
- [x] **v2.0.0 (Medallion):** Refactorización a arquitectura de 3 capas (`bronze`, `silver`, `gold`), DDL estricto, `UPSERT` atómico y cálculo de variación diaria.
- [x] **v3.0.0 (Backfill, Serving API & Testing):** Ventana móvil de 30 días con auto-reparación de huecos, migración a `api.frankfurter.dev/v1`, microservicio **FastAPI** de solo lectura sobre `gold.resumen_divisas` y suite de tests con **`pytest`**.
- [ ] **v4.0.0 (Cloud Lakehouse - DP-750):** Migración a **Azure Databricks** (ADLS Gen2 / Unity Catalog Volumes, PySpark, Delta Tables con `MERGE INTO` y Databricks Workflows).