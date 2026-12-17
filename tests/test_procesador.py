import pandas as pd
import pytest
from src.etl.procesador import procesar_silver, procesar_gold


def test_procesar_silver_conserva_divisas_normaliza_y_mantiene_6_decimales():
    df_bronze = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-04", "moneda_base": " eur ", "moneda_destino": " usd ", "tasa_cambio": 1.0567891},
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.0567894},  # Duplicado: debe quedarse este
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.8312346},
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "MXN", "tasa_cambio": 21.456123},
        {"fecha_actualizacion": "2026-12-04", "moneda_base": "EUR", "moneda_destino": "CAD", "tasa_cambio": "invalido"},  # Debe descartarse
    ])

    resultado = procesar_silver(df_bronze)

    assert len(resultado) == 3
    assert list(resultado["moneda_destino"]) == ["GBP", "MXN", "USD"]
    assert resultado.loc[resultado["moneda_destino"] == "USD", "moneda_base"].iloc[0] == "EUR"
    assert resultado.loc[resultado["moneda_destino"] == "USD", "tasa_cambio"].iloc[0] == pytest.approx(1.056789)
    assert resultado.loc[resultado["moneda_destino"] == "GBP", "tasa_cambio"].iloc[0] == pytest.approx(0.831235)
    assert resultado.loc[resultado["moneda_destino"] == "MXN", "tasa_cambio"].iloc[0] == pytest.approx(21.456123)


def test_procesar_silver_devuelve_none_si_vacio():
    assert procesar_silver(None) is None
    assert procesar_silver(pd.DataFrame()) is None


def test_procesar_gold_filtra_estrategicas_y_calcula_variacion_sin_distorsion():
    # Fechas desordenadas + caso de precisión (1.054 -> 1.056 = +0.19%, no +0.95%) + divisa no estratégica (MXN)
    df_silver = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-02", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.056000},
        {"fecha_actualizacion": "2026-12-01", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.054000},
        {"fecha_actualizacion": "2026-12-01", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.800000},
        {"fecha_actualizacion": "2026-12-02", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.840000},
        {"fecha_actualizacion": "2026-12-01", "moneda_base": "EUR", "moneda_destino": "MXN", "tasa_cambio": 21.450000},
    ])

    resultado = procesar_gold(df_silver)

    assert set(resultado["moneda_destino"]) == {"USD", "GBP"}

    usd = resultado[resultado["moneda_destino"] == "USD"].reset_index(drop=True)
    gbp = resultado[resultado["moneda_destino"] == "GBP"].reset_index(drop=True)

    assert pd.isna(usd.loc[0, "variacion_diaria_pct"])
    assert usd.loc[1, "variacion_diaria_pct"] == pytest.approx(0.19)
    assert usd.loc[1, "tasa_cambio"] == pytest.approx(1.056)

    assert pd.isna(gbp.loc[0, "variacion_diaria_pct"])
    assert gbp.loc[1, "variacion_diaria_pct"] == pytest.approx(5.0)

    # Con solo 2 días no hay histórico suficiente para ventanas de 7 y 30 sesiones
    assert pd.isna(usd.loc[1, "media_movil_7d"])
    assert pd.isna(usd.loc[1, "media_movil_30d"])
    assert pd.isna(usd.loc[1, "volatilidad_30d"])


def test_procesar_gold_calcula_medias_moviles_y_volatilidad():
    fechas = pd.date_range("2026-10-01", periods=31, freq="B").strftime("%Y-%m-%d")
    df_silver = pd.DataFrame([
        {
            "fecha_actualizacion": fecha,
            "moneda_base": "EUR",
            "moneda_destino": "USD",
            "tasa_cambio": round(1.00 + 0.01 * i, 6),
        }
        for i, fecha in enumerate(fechas)
    ])

    resultado = procesar_gold(df_silver).reset_index(drop=True)

    # Ventana de 7 sesiones: NaN en índice 5 (día 6), valor exacto en índice 6 (día 7)
    assert pd.isna(resultado.loc[5, "media_movil_7d"])
    assert resultado.loc[6, "media_movil_7d"] == pytest.approx(1.03)

    # Ventana de 30 sesiones: NaN en índice 28 (día 29), valor exacto en índice 29 (día 30)
    assert pd.isna(resultado.loc[28, "media_movil_30d"])
    assert resultado.loc[29, "media_movil_30d"] == pytest.approx(1.145)

    # Volatilidad de 30 variaciones diarias requiere 31 cierres: NaN en índice 29, poblada en índice 30
    assert pd.isna(resultado.loc[29, "volatilidad_30d"])
    assert pd.notna(resultado.loc[30, "volatilidad_30d"])
    assert resultado.loc[30, "volatilidad_30d"] > 0


def test_procesar_gold_devuelve_none_si_vacio():
    assert procesar_gold(None) is None
    assert procesar_gold(pd.DataFrame()) is None