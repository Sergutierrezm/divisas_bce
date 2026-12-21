from typing import List, Optional
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from src.database import obtener_motor_bd

app = FastAPI(
    title="API Tipos de Cambio BCE (Medallion Gold & Ops)",
    description="Capa de Serving (solo lectura) sobre gold.resumen_divisas y auditoría operativa (ops.etl_runs) en PostgreSQL.",
    version="3.1.0",
)

engine = obtener_motor_bd()
DIVISAS_SOPORTADAS = {"USD", "JPY", "GBP", "CHF"}


class CotizacionOut(BaseModel):
    fecha_actualizacion: str
    moneda_base: str
    moneda_destino: str
    tasa_cambio: float
    variacion_diaria_pct: Optional[float] = None
    media_movil_7d: Optional[float] = None
    media_movil_30d: Optional[float] = None
    volatilidad_30d: Optional[float] = None


class EtlRunOut(BaseModel):
    run_id: int
    modo: str
    dias_ventana: Optional[int] = None
    inicio_utc: str
    fin_utc: Optional[str] = None
    duracion_seg: Optional[float] = None
    filas_bronze: int = 0
    filas_silver: int = 0
    filas_descartadas_dq: int = 0
    anomalias_dq: int = 0
    filas_gold: int = 0
    estado: str
    mensaje_error: Optional[str] = None


def _a_float_opcional(valor) -> Optional[float]:
    return float(valor) if valor is not None else None


def _a_str_opcional(valor) -> Optional[str]:
    return str(valor) if valor is not None else None


def _mapear_cotizaciones(filas) -> List[CotizacionOut]:
    return [
        CotizacionOut(
            fecha_actualizacion=str(f["fecha_actualizacion"]),
            moneda_base=f["moneda_base"],
            moneda_destino=f["moneda_destino"],
            tasa_cambio=float(f["tasa_cambio"]),
            variacion_diaria_pct=_a_float_opcional(f.get("variacion_diaria_pct")),
            media_movil_7d=_a_float_opcional(f.get("media_movil_7d")),
            media_movil_30d=_a_float_opcional(f.get("media_movil_30d")),
            volatilidad_30d=_a_float_opcional(f.get("volatilidad_30d")),
        )
        for f in filas
    ]


def _mapear_runs(filas) -> List[EtlRunOut]:
    return [
        EtlRunOut(
            run_id=int(f["run_id"]),
            modo=f["modo"],
            dias_ventana=int(f["dias_ventana"]) if f.get("dias_ventana") is not None else None,
            inicio_utc=str(f["inicio_utc"]),
            fin_utc=_a_str_opcional(f.get("fin_utc")),
            duracion_seg=_a_float_opcional(f.get("duracion_seg")),
            filas_bronze=int(f.get("filas_bronze") or 0),
            filas_silver=int(f.get("filas_silver") or 0),
            filas_descartadas_dq=int(f.get("filas_descartadas_dq") or 0),
            anomalias_dq=int(f.get("anomalias_dq") or 0),
            filas_gold=int(f.get("filas_gold") or 0),
            estado=f["estado"],
            mensaje_error=f.get("mensaje_error"),
        )
        for f in filas
    ]


@app.get("/health", tags=["Sistema"])
def health_check():
    """Verifica que la API y PostgreSQL responden correctamente."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1;"))
        return {"status": "ok", "database": "connected", "layer": "gold"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Error de conexión con BD: {e}")


@app.get("/divisas/latest", response_model=List[CotizacionOut], tags=["Divisas (Gold)"])
def obtener_ultimas_cotizaciones():
    """Devuelve la última cotización disponible y sus métricas financieras para las 4 divisas."""
    query = text("""
        SELECT
            fecha_actualizacion,
            moneda_base,
            moneda_destino,
            tasa_cambio,
            variacion_diaria_pct,
            media_movil_7d,
            media_movil_30d,
            volatilidad_30d
        FROM gold.resumen_divisas
        WHERE fecha_actualizacion = (SELECT MAX(fecha_actualizacion) FROM gold.resumen_divisas)
        ORDER BY moneda_destino ASC;
    """)

    with engine.connect() as conn:
        filas = conn.execute(query).mappings().all()

    if not filas:
        raise HTTPException(status_code=404, detail="No hay datos disponibles en la capa Gold.")

    return _mapear_cotizaciones(filas)


@app.get("/divisas/{moneda}/historico", response_model=List[CotizacionOut], tags=["Divisas (Gold)"])
def obtener_historico_divisa(
    moneda: str,
    dias: int = Query(default=30, ge=1, le=365, description="Número de días hábiles a devolver"),
):
    """Devuelve la serie temporal ordenada cronológicamente con métricas financieras."""
    moneda_norm = moneda.upper().strip()
    if moneda_norm not in DIVISAS_SOPORTADAS:
        raise HTTPException(
            status_code=404,
            detail=f"Divisa '{moneda_norm}' no soportada. Valores válidos: {sorted(DIVISAS_SOPORTADAS)}",
        )

    query = text("""
        SELECT
            fecha_actualizacion,
            moneda_base,
            moneda_destino,
            tasa_cambio,
            variacion_diaria_pct,
            media_movil_7d,
            media_movil_30d,
            volatilidad_30d
        FROM (
            SELECT
                fecha_actualizacion,
                moneda_base,
                moneda_destino,
                tasa_cambio,
                variacion_diaria_pct,
                media_movil_7d,
                media_movil_30d,
                volatilidad_30d
            FROM gold.resumen_divisas
            WHERE moneda_destino = :moneda
            ORDER BY fecha_actualizacion DESC
            LIMIT :dias
        ) sub
        ORDER BY fecha_actualizacion ASC;
    """)

    with engine.connect() as conn:
        filas = conn.execute(query, {"moneda": moneda_norm, "dias": dias}).mappings().all()

    return _mapear_cotizaciones(filas)


@app.get("/ops/runs", response_model=List[EtlRunOut], tags=["Observabilidad (Ops)"])
def obtener_ejecuciones_etl(
    limite: int = Query(default=10, ge=1, le=100, description="Número máximo de ejecuciones recientes a devolver"),
):
    """Devuelve el historial de auditoría de ejecuciones del pipeline desde ops.etl_runs."""
    query = text("""
        SELECT
            run_id,
            modo,
            dias_ventana,
            inicio_utc,
            fin_utc,
            duracion_seg,
            filas_bronze,
            filas_silver,
            filas_descartadas_dq,
            anomalias_dq,
            filas_gold,
            estado,
            mensaje_error
        FROM ops.etl_runs
        ORDER BY run_id DESC
        LIMIT :limite;
    """)

    with engine.connect() as conn:
        filas = conn.execute(query, {"limite": limite}).mappings().all()

    return _mapear_runs(filas)