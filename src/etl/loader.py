import pandas as pd
from sqlalchemy import text

from src.database import obtener_motor_bd
from src.logger import obtener_logger

logger = obtener_logger(__name__)


def obtener_fechas_bronze(fecha_desde):
    """Devuelve un conjunto (set) con las fechas ya registradas en Bronze desde fecha_desde."""
    query = text("""
        SELECT DISTINCT fecha_actualizacion
        FROM bronze.tipos_cambio_raw
        WHERE fecha_actualizacion >= :fecha_desde;
    """)

    try:
        engine = obtener_motor_bd()
        with engine.connect() as conn:
            resultado = conn.execute(query, {"fecha_desde": fecha_desde})
            return {str(fila[0]) for fila in resultado}
    except Exception as e:
        logger.error("Error al consultar fechas en Bronze: %s", e)
        return set()


def cargar_bronze(df):
    """UPSERT de las 29 divisas crudas en bronze.tipos_cambio_raw."""
    if df is None or df.empty:
        return False

    query = text("""
        INSERT INTO bronze.tipos_cambio_raw (fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio)
        VALUES (:fecha_actualizacion, :moneda_base, :moneda_destino, :tasa_cambio)
        ON CONFLICT (fecha_actualizacion, moneda_destino)
        DO UPDATE SET
            tasa_cambio = EXCLUDED.tasa_cambio,
            fecha_ingesta = CURRENT_TIMESTAMP;
    """)

    try:
        engine = obtener_motor_bd()
        with engine.begin() as conn:
            conn.execute(query, df.to_dict(orient="records"))
        logger.info("Bronze actualizado: %d registros procesados (UPSERT).", len(df))
        return True
    except Exception as e:
        logger.error("Error en carga Bronze: %s", e)
        return False


def leer_bronze():
    """Lee todo el histórico de Bronze para reprocesar Silver y Gold sin llamar a la API."""
    try:
        engine = obtener_motor_bd()
        query = "SELECT fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio FROM bronze.tipos_cambio_raw;"
        return pd.read_sql(query, engine)
    except Exception as e:
        logger.error("Error al leer Bronze: %s", e)
        return None


def cargar_silver(df):
    """UPSERT de las 29 divisas limpias en silver.tipos_cambio_limpio."""
    if df is None or df.empty:
        return False

    query = text("""
        INSERT INTO silver.tipos_cambio_limpio (fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio)
        VALUES (:fecha_actualizacion, :moneda_base, :moneda_destino, :tasa_cambio)
        ON CONFLICT (fecha_actualizacion, moneda_destino)
        DO UPDATE SET tasa_cambio = EXCLUDED.tasa_cambio;
    """)

    try:
        engine = obtener_motor_bd()
        with engine.begin() as conn:
            conn.execute(query, df.to_dict(orient="records"))
        logger.info("Silver actualizado: %d registros procesados (UPSERT).", len(df))
        return True
    except Exception as e:
        logger.error("Error en carga Silver: %s", e)
        return False


def leer_silver():
    """Lee todo el histórico de Silver para calcular métricas de negocio en Gold."""
    try:
        engine = obtener_motor_bd()
        query = "SELECT fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio FROM silver.tipos_cambio_limpio;"
        return pd.read_sql(query, engine)
    except Exception as e:
        logger.error("Error al leer Silver: %s", e)
        return None


def cargar_gold(df):
    """UPSERT de métricas de negocio en gold.resumen_divisas."""
    if df is None or df.empty:
        return False

    query = text("""
        INSERT INTO gold.resumen_divisas (
            fecha_actualizacion,
            moneda_base,
            moneda_destino,
            tasa_cambio,
            variacion_diaria_pct,
            media_movil_7d,
            media_movil_30d,
            volatilidad_30d
        )
        VALUES (
            :fecha_actualizacion,
            :moneda_base,
            :moneda_destino,
            :tasa_cambio,
            :variacion_diaria_pct,
            :media_movil_7d,
            :media_movil_30d,
            :volatilidad_30d
        )
        ON CONFLICT (fecha_actualizacion, moneda_destino)
        DO UPDATE SET
            tasa_cambio = EXCLUDED.tasa_cambio,
            variacion_diaria_pct = EXCLUDED.variacion_diaria_pct,
            media_movil_7d = EXCLUDED.media_movil_7d,
            media_movil_30d = EXCLUDED.media_movil_30d,
            volatilidad_30d = EXCLUDED.volatilidad_30d;
    """)

    registros = [
        {k: (None if pd.isna(v) else v) for k, v in fila.items()}
        for fila in df.to_dict(orient="records")
    ]

    try:
        engine = obtener_motor_bd()
        with engine.begin() as conn:
            conn.execute(query, registros)
        logger.info("Gold actualizado: %d registros procesados (UPSERT).", len(registros))
        return True
    except Exception as e:
        logger.error("Error en carga Gold: %s", e)
        return False


def iniciar_run_etl(modo: str, dias_ventana: int | None, inicio_utc) -> int | None:
    """Registra el inicio de una ejecución en ops.etl_runs y devuelve su run_id."""
    query = text("""
        INSERT INTO ops.etl_runs (modo, dias_ventana, inicio_utc, estado)
        VALUES (:modo, :dias_ventana, :inicio_utc, 'RUNNING')
        RETURNING run_id;
    """)

    try:
        engine = obtener_motor_bd()
        with engine.begin() as conn:
            return conn.execute(
                query,
                {
                    "modo": modo,
                    "dias_ventana": dias_ventana,
                    "inicio_utc": inicio_utc,
                },
            ).scalar_one()
    except Exception as e:
        logger.error("Error al iniciar auditoría en ops.etl_runs: %s", e)
        return None


def finalizar_run_etl(
    run_id: int | None,
    estado: str,
    inicio_utc,
    fin_utc,
    filas_bronze: int = 0,
    filas_silver: int = 0,
    filas_descartadas_dq: int = 0,
    anomalias_dq: int = 0,
    filas_gold: int = 0,
    mensaje_error: str | None = None,
) -> bool:
    """Actualiza el registro de ejecución en ops.etl_runs con métricas finales y estado."""
    if run_id is None:
        return False

    duracion_seg = round((fin_utc - inicio_utc).total_seconds(), 2)
    query = text("""
        UPDATE ops.etl_runs
        SET
            fin_utc = :fin_utc,
            duracion_seg = :duracion_seg,
            filas_bronze = :filas_bronze,
            filas_silver = :filas_silver,
            filas_descartadas_dq = :filas_descartadas_dq,
            anomalias_dq = :anomalias_dq,
            filas_gold = :filas_gold,
            estado = :estado,
            mensaje_error = :mensaje_error
        WHERE run_id = :run_id;
    """)

    try:
        engine = obtener_motor_bd()
        with engine.begin() as conn:
            conn.execute(
                query,
                {
                    "run_id": run_id,
                    "fin_utc": fin_utc,
                    "duracion_seg": duracion_seg,
                    "filas_bronze": filas_bronze,
                    "filas_silver": filas_silver,
                    "filas_descartadas_dq": filas_descartadas_dq,
                    "anomalias_dq": anomalias_dq,
                    "filas_gold": filas_gold,
                    "estado": estado,
                    "mensaje_error": mensaje_error,
                },
            )
        logger.info(
            "Auditoría ops.etl_runs cerrada (run_id=%d, estado=%s, duración=%.2fs).",
            run_id,
            estado,
            duracion_seg,
        )
        return True
    except Exception as e:
        logger.error("Error al finalizar auditoría en ops.etl_runs: %s", e)
        return False