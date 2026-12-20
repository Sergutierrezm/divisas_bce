import argparse
from datetime import datetime, timezone

from src.etl.calidad import validar_calidad_silver
from src.etl.extractor import extraer_historico
from src.etl.loader import (
    cargar_bronze,
    cargar_gold,
    cargar_silver,
    finalizar_run_etl,
    iniciar_run_etl,
    leer_bronze,
    leer_silver,
    obtener_fechas_bronze,
)
from src.etl.procesador import procesar_gold, procesar_silver
from src.logger import obtener_logger

logger = obtener_logger(__name__)


def ejecutar_pipeline(dias_ventana: int = 30, reprocesar: bool = False):
    modo = "reprocesar" if reprocesar else "ventana_movil"
    ventana_auditoria = None if reprocesar else dias_ventana
    inicio_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    run_id = iniciar_run_etl(
        modo=modo,
        dias_ventana=ventana_auditoria,
        inicio_utc=inicio_utc,
    )

    metricas = {
        "filas_bronze": 0,
        "filas_silver": 0,
        "filas_descartadas_dq": 0,
        "anomalias_dq": 0,
        "filas_gold": 0,
    }
    estado = "FAILED"
    mensaje_error = None

    try:
        # --- CAPA BRONZE ---
        if reprocesar:
            logger.info("Iniciando reprocesado Medallion desde Bronze (run_id=%s).", run_id)
            df_raw = leer_bronze()
            if df_raw is None or df_raw.empty:
                raise RuntimeError("Reprocesado abortado: no hay datos en Bronze.")
            logger.info("CAPA BRONZE: %d registros recuperados localmente.", len(df_raw))
        else:
            logger.info(
                "Iniciando Pipeline Medallion [ventana=%d días] (run_id=%s).",
                dias_ventana,
                run_id,
            )
            df_raw = extraer_historico(dias=dias_ventana)
            if df_raw is None or df_raw.empty:
                raise RuntimeError("Pipeline abortado en Bronze: sin datos de origen.")

            fechas_api = set(df_raw["fecha_actualizacion"].unique())
            fechas_bd = obtener_fechas_bronze(min(fechas_api))
            fechas_faltantes = sorted(fechas_api - fechas_bd)

            if fechas_faltantes:
                logger.info(
                    "Auditoría Bronze: %d días faltantes detectados (%s a %s).",
                    len(fechas_faltantes),
                    fechas_faltantes[0],
                    fechas_faltantes[-1],
                )
            else:
                logger.info(
                    "Auditoría Bronze: histórico completo. Actualizando última fecha (%s).",
                    max(fechas_api),
                )

            if not cargar_bronze(df_raw):
                raise RuntimeError("Pipeline abortado en carga de Bronze.")

        metricas["filas_bronze"] = len(df_raw)

        # --- CAPA SILVER + DATA QUALITY ---
        df_silver = procesar_silver(df_raw)
        if df_silver is None:
            raise RuntimeError("Pipeline abortado en transformación de Silver.")

        df_silver_valido, reporte_dq = validar_calidad_silver(df_silver)
        metricas["filas_descartadas_dq"] = reporte_dq["filas_descartadas"]
        metricas["anomalias_dq"] = reporte_dq["anomalias_detectadas"]

        if df_silver_valido.empty:
            raise RuntimeError("Pipeline abortado: Data Quality descartó todos los registros de Silver.")

        if not cargar_silver(df_silver_valido):
            raise RuntimeError("Pipeline abortado en carga de Silver.")

        metricas["filas_silver"] = len(df_silver_valido)

        # --- CAPA GOLD ---
        df_silver_hist = leer_silver()
        df_gold = procesar_gold(df_silver_hist)
        if df_gold is None or df_gold.empty or not cargar_gold(df_gold):
            raise RuntimeError("Pipeline abortado en Gold.")

        metricas["filas_gold"] = len(df_gold)
        estado = "SUCCESS"
        logger.info("Pipeline Medallion completado con éxito (run_id=%s).", run_id)

    except Exception as e:
        mensaje_error = str(e)
        logger.error("%s", mensaje_error)
    finally:
        fin_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        finalizar_run_etl(
            run_id=run_id,
            estado=estado,
            inicio_utc=inicio_utc,
            fin_utc=fin_utc,
            mensaje_error=mensaje_error,
            **metricas,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pipeline ETL Medallion - Tipos de cambio BCE")
    parser.add_argument(
        "--dias",
        type=int,
        default=30,
        help="Ventana móvil de días a sincronizar (por defecto 30).",
    )
    parser.add_argument(
        "--reprocesar",
        action="store_true",
        help="Reconstruye Silver y Gold desde el histórico completo de Bronze sin consultar la API.",
    )
    args = parser.parse_args()

    if not args.reprocesar and args.dias <= 0:
        parser.error("El parámetro --dias debe ser mayor que 0.")

    ejecutar_pipeline(dias_ventana=args.dias, reprocesar=args.reprocesar)