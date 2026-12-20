import pandas as pd

from src.logger import obtener_logger

logger = obtener_logger(__name__)

DIVISAS_ESTRATEGICAS = ["USD", "JPY", "GBP", "CHF"]


def procesar_silver(df: pd.DataFrame) -> pd.DataFrame | None:
    """Limpia, normaliza y deduplica las 29 divisas manteniendo 6 decimales."""
    if df is None or df.empty:
        return None

    try:
        columnas = ["fecha_actualizacion", "moneda_base", "moneda_destino", "tasa_cambio"]
        df_silver = df[columnas].copy()

        df_silver["moneda_base"] = df_silver["moneda_base"].astype(str).str.strip().str.upper()
        df_silver["moneda_destino"] = df_silver["moneda_destino"].astype(str).str.strip().str.upper()
        df_silver["tasa_cambio"] = pd.to_numeric(df_silver["tasa_cambio"], errors="coerce").round(6)

        df_silver = (
            df_silver.dropna(subset=columnas)
            .drop_duplicates(subset=["fecha_actualizacion", "moneda_destino"], keep="last")
            .sort_values(by=["fecha_actualizacion", "moneda_destino"])
            .reset_index(drop=True)
        )

        logger.info("Transformación Silver completada: %d registros listos.", len(df_silver))
        return df_silver
    except Exception as e:
        logger.error("Error en transformación Silver: %s", e)
        return None


def procesar_gold(
    df_silver_hist: pd.DataFrame,
    divisas: list[str] | None = None,
) -> pd.DataFrame | None:
    """Filtra divisas estratégicas y calcula métricas financieras sobre precisión real."""
    if df_silver_hist is None or df_silver_hist.empty:
        return None

    try:
        divisas_objetivo = divisas if divisas is not None else DIVISAS_ESTRATEGICAS
        df_gold = df_silver_hist[
            df_silver_hist["moneda_destino"].isin(divisas_objetivo)
        ].copy()

        if df_gold.empty:
            return df_gold

        df_gold["tasa_cambio"] = df_gold["tasa_cambio"].astype(float)
        df_gold = df_gold.sort_values(
            by=["moneda_destino", "fecha_actualizacion"]
        ).reset_index(drop=True)

        grupos_tasa = df_gold.groupby("moneda_destino")["tasa_cambio"]

        # Calculamos variación y volatilidad sobre los 6 decimales reales antes de redondear
        var_pct_raw = grupos_tasa.pct_change() * 100
        df_gold["variacion_diaria_pct"] = var_pct_raw.round(2)

        df_gold["media_movil_7d"] = grupos_tasa.transform(
            lambda s: s.rolling(window=7, min_periods=7).mean()
        ).round(4)

        df_gold["media_movil_30d"] = grupos_tasa.transform(
            lambda s: s.rolling(window=30, min_periods=30).mean()
        ).round(4)

        df_gold["volatilidad_30d"] = (
            var_pct_raw.groupby(df_gold["moneda_destino"])
            .transform(lambda s: s.rolling(window=30, min_periods=30).std())
            .round(2)
        )

        # Redondeo de presentación al final (4 decimales estándar FX)
        df_gold["tasa_cambio"] = df_gold["tasa_cambio"].round(4)

        logger.info("Transformación Gold completada: %d registros con métricas.", len(df_gold))
        return df_gold
    except Exception as e:
        logger.error("Error en transformación Gold: %s", e)
        return None