from datetime import date, timedelta
import pandas as pd

from src.etl.calidad import validar_calidad_silver


def test_validar_calidad_deja_pasar_registros_validos():
    df = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-15", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.073300},
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.070400},
    ])

    df_valido, reporte = validar_calidad_silver(df)

    assert len(df_valido) == 2
    assert reporte == {
        "filas_entrada": 2,
        "filas_validas": 2,
        "filas_descartadas": 0,
        "anomalias_detectadas": 0,
    }


def test_validar_calidad_descarta_tasas_no_positivas_iso_invalido_y_fecha_futura():
    fecha_futura = (date.today() + timedelta(days=5)).isoformat()
    df = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.070400},
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EUR", "moneda_destino": "GBP", "tasa_cambio": 0.0},
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EUR", "moneda_destino": "JPY", "tasa_cambio": -170.5},
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EUR", "moneda_destino": "US", "tasa_cambio": 1.05},
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EURO", "moneda_destino": "CHF", "tasa_cambio": 0.93},
        {"fecha_actualizacion": fecha_futura, "moneda_base": "EUR", "moneda_destino": "CAD", "tasa_cambio": 1.48},
    ])

    df_valido, reporte = validar_calidad_silver(df)

    assert len(df_valido) == 1
    assert df_valido.iloc[0]["moneda_destino"] == "USD"
    assert reporte["filas_descartadas"] == 5


def test_validar_calidad_detecta_anomalia_sin_descartar_registro():
    df = pd.DataFrame([
        {"fecha_actualizacion": "2026-12-15", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.000000},
        {"fecha_actualizacion": "2026-12-16", "moneda_base": "EUR", "moneda_destino": "USD", "tasa_cambio": 1.200000},
    ])

    df_valido, reporte = validar_calidad_silver(df, umbral_salto_pct=15.0)

    assert len(df_valido) == 2
    assert reporte["filas_descartadas"] == 0
    assert reporte["anomalias_detectadas"] == 1


def test_validar_calidad_soporta_dataframe_vacio_o_none():
    df_vacio, reporte_none = validar_calidad_silver(None)
    assert df_vacio.empty
    assert reporte_none["filas_entrada"] == 0

    df_vacio_2, reporte_empty = validar_calidad_silver(pd.DataFrame())
    assert df_vacio_2.empty
    assert reporte_empty["filas_entrada"] == 0