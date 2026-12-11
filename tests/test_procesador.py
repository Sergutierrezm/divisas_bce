import pandas as pd
import pytest
from src.etl.procesador import procesar_silver, procesar_gold


def test_procesar_silver_filtra_divisas_y_redondea():
    df_bronze = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.05678},
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.83123},
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "MXN", "tasa_cambio": 21.456},
    ])

    resultado = procesar_silver(df_bronze)

    assert len(resultado) == 2
    assert list(resultado["moneda_destino"]) == ["GBP", "USD"]  # Filtrado y ordenado alfabéticamente
    assert resultado.loc[resultado["moneda_destino"] == "GBP", "tasa_cambio"].iloc[0] == 0.83
    assert resultado.loc[resultado["moneda_destino"] == "USD", "tasa_cambio"].iloc[0] == 1.06


def test_procesar_silver_devuelve_none_si_vacio():
    assert procesar_silver(None) is None
    assert procesar_silver(pd.DataFrame()) is None


def test_procesar_gold_calcula_variacion_por_moneda_y_fecha():
    # Metemos fechas desordenadas a propósito para validar que procesar_gold ordena antes del pct_change
    df_silver = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-02", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.10},
        {"fecha_actualizacion": "2026-12-01", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.00},
        {"fecha_actualizacion": "2026-12-01", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.80},
        {"fecha_actualizacion": "2026-12-02", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.84},
    ])

    resultado = procesar_gold(df_silver)

    usd = resultado[resultado["moneda_destino"] == "USD"].reset_index(drop=True)
    gbp = resultado[resultado["moneda_destino"] == "GBP"].reset_index(drop=True)

    # Primer día sin histórico previo -> NaN; segundo día -> variación exacta
    assert pd.isna(usd.loc[0, "variacion_diaria_pct"])
    assert usd.loc[1, "variacion_diaria_pct"] == pytest.approx(10.0)

    assert pd.isna(gbp.loc[0, "variacion_diaria_pct"])
    assert gbp.loc[1, "variacion_diaria_pct"] == pytest.approx(5.0)


def test_procesar_gold_devuelve_none_si_vacio():
    assert procesar_gold(None) is None
    assert procesar_gold(pd.DataFrame()) is None