from datetime import date
import pandas as pd

from src.logger import obtener_logger

logger = obtener_logger(__name__)

PATRON_ISO_3 = r"^[A-Z]{3}$"


def validar_calidad_silver(
    df: pd.DataFrame | None,
    umbral_salto_pct: float = 15.0,
) -> tuple[pd.DataFrame, dict]:
    """Valida reglas de calidad sobre Silver y detecta anomalías de variación diaria."""
    reporte = {
        "filas_entrada": 0,
        "filas_validas": 0,
        "filas_descartadas": 0,
        "anomalias_detectadas": 0,
    }

    if df is None or df.empty:
        return pd.DataFrame(), reporte

    reporte["filas_entrada"] = len(df)
    trabajo = df.copy()

    fechas_parseadas = pd.to_datetime(trabajo["fecha_actualizacion"], errors="coerce")
    tasas_numericas = pd.to_numeric(trabajo["tasa_cambio"], errors="coerce")
    hoy = pd.Timestamp(date.today())

    regla_tasa = tasas_numericas > 0
    regla_iso_base = trabajo["moneda_base"].astype(str).str.match(PATRON_ISO_3, na=False)
    regla_iso_destino = trabajo["moneda_destino"].astype(str).str.match(PATRON_ISO_3, na=False)
    regla_fecha = fechas_parseadas.notna() & (fechas_parseadas <= hoy)

    mascara_valida = regla_tasa & regla_iso_base & regla_iso_destino & regla_fecha
    df_valido = trabajo[mascara_valida].copy().reset_index(drop=True)

    descartadas = int((~mascara_valida).sum())
    reporte["filas_validas"] = len(df_valido)
    reporte["filas_descartadas"] = descartadas

    if descartadas > 0:
        logger.warning(
            "Data Quality descartó %d registros inválidos (tasa<=0: %d, ISO inválido: %d, fecha inválida/futura: %d).",
            descartadas,
            int((~regla_tasa).sum()),
            int((~(regla_iso_base & regla_iso_destino)).sum()),
            int((~regla_fecha).sum()),
        )

    # Regla blanda: detectar variaciones diarias extremas sin eliminar el registro
    if not df_valido.empty:
        ordenado = df_valido.assign(
            _fecha_ord=pd.to_datetime(df_valido["fecha_actualizacion"]),
            _tasa_num=pd.to_numeric(df_valido["tasa_cambio"], errors="coerce"),
        ).sort_values(by=["moneda_destino", "_fecha_ord"])

        variaciones = (
            ordenado.groupby("moneda_destino")["_tasa_num"]
            .pct_change()
            .abs()
            * 100
        )
        anomalias = ordenado[variaciones > umbral_salto_pct]
        reporte["anomalias_detectadas"] = len(anomalias)

        for idx, fila in anomalias.iterrows():
            logger.warning(
                "Anomalía detectada: %s en %s varió %.2f%% (umbral %.1f%%).",
                fila["moneda_destino"],
                fila["fecha_actualizacion"],
                variaciones.loc[idx],
                umbral_salto_pct,
            )

    logger.info(
        "Validación Data Quality completada: %d válidas, %d descartadas, %d anomalías.",
        reporte["filas_validas"],
        reporte["filas_descartadas"],
        reporte["anomalias_detectadas"],
    )
    return df_valido, reporte