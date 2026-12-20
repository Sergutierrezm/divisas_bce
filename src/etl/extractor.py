from datetime import date, timedelta
import pandas as pd
import requests

from src.logger import obtener_logger

logger = obtener_logger(__name__)

BASE_URL = "https://api.frankfurter.dev/v1"


def extraer_datos():
    """Conecta a la API de Frankfurter y obtiene los tipos de cambio del Euro."""
    url = f"{BASE_URL}/latest?from=EUR"

    try:
        logger.info("Descargando tipos de cambio oficiales del Banco Central Europeo...")
        respuesta = requests.get(url, timeout=10)
        respuesta.raise_for_status()

        datos_json = respuesta.json()
        tasas = datos_json.get("rates", {})
        fecha = datos_json.get("date")

        df = pd.DataFrame(list(tasas.items()), columns=["moneda_destino", "tasa_cambio"])
        df["moneda_base"] = "EUR"
        df["fecha_actualizacion"] = fecha

        logger.info("Extracción completada: %d divisas obtenidas.", len(df))
        return df

    except Exception as e:
        logger.error("Error en la extracción: %s", e)
        return None


def extraer_historico(dias=30):
    """Descarga el histórico de tipos de cambio de los últimos N días (Backfill)."""
    fecha_fin = date.today()
    fecha_inicio = fecha_fin - timedelta(days=dias)
    url = f"{BASE_URL}/{fecha_inicio}..{fecha_fin}?from=EUR"

    try:
        logger.info("Descargando histórico del BCE (%s a %s)...", fecha_inicio, fecha_fin)
        respuesta = requests.get(url, timeout=15)
        respuesta.raise_for_status()

        datos_json = respuesta.json()
        rates_por_fecha = datos_json.get("rates", {})

        registros = []
        for fecha, tasas_dia in rates_por_fecha.items():
            for moneda, tasa in tasas_dia.items():
                registros.append({
                    "moneda_destino": moneda,
                    "tasa_cambio": tasa,
                    "moneda_base": "EUR",
                    "fecha_actualizacion": fecha,
                })

        df = pd.DataFrame(registros)
        logger.info(
            "Backfill extraído: %d registros (%d días hábiles).",
            len(df),
            len(rates_por_fecha),
        )
        return df

    except Exception as e:
        logger.error("Error en la extracción histórica: %s", e)
        return None