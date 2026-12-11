from typing import List, Optional
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from src.database import obtener_motor_bd

app = FastAPI(
    title="API Tipos de Cambio BCE (Medallion Gold)",
    description="Capa de Serving (solo lectura) sobre gold.resumen_divisas en PostgreSQL.",
    version="3.0.0",
)

engine = obtener_motor_bd()
DIVISAS_SOPORTADAS = {"USD", "JPY", "GBP", "CHF"}


class CotizacionOut(BaseModel):
    fecha_actualizacion: str
    moneda_base: str
    moneda_destino: str
    tasa_cambio: float
    variacion_diaria_pct: Optional[float] = None


def _mapear_cotizaciones(filas) -> List[CotizacionOut]:
    return [
        CotizacionOut(
            fecha_actualizacion=str(f["fecha_actualizacion"]),
            moneda_base=f["moneda_base"],
            moneda_destino=f["moneda_destino"],
            tasa_cambio=float(f["tasa_cambio"]),
            variacion_diaria_pct=(
                float(f["variacion_diaria_pct"]) if f["variacion_diaria_pct"] is not None else None
            ),
        )
        for f in filas
    ]


@app.get("/health")
def health_check():
    """Verifica que la API y PostgreSQL responden correctamente."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1;"))
        return {"status": "ok", "database": "connected", "layer": "gold"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Error de conexión con BD: {e}")


@app.get("/divisas/latest", response_model=List[CotizacionOut])
def obtener_ultimas_cotizaciones():
    """Devuelve la última cotización disponible y su variación diaria para las 4 divisas."""
    query = text("""
        SELECT fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio, variacion_diaria_pct
        FROM gold.resumen_divisas
        WHERE fecha_actualizacion = (SELECT MAX(fecha_actualizacion) FROM gold.resumen_divisas)
        ORDER BY moneda_destino ASC;
    """)

    with engine.connect() as conn:
        filas = conn.execute(query).mappings().all()

    if not filas:
        raise HTTPException(status_code=404, detail="No hay datos disponibles en la capa Gold.")

    return _mapear_cotizaciones(filas)


@app.get("/divisas/{moneda}/historico", response_model=List[CotizacionOut])
def obtener_historico_divisa(
    moneda: str,
    dias: int = Query(default=30, ge=1, le=365, description="Número de días hábiles a devolver"),
):
    """Devuelve la serie temporal ordenada cronológicamente para una divisa concreta."""
    moneda_norm = moneda.upper().strip()
    if moneda_norm not in DIVISAS_SOPORTADAS:
        raise HTTPException(
            status_code=404,
            detail=f"Divisa '{moneda_norm}' no soportada. Valores válidos: {sorted(DIVISAS_SOPORTADAS)}",
        )

    query = text("""
        SELECT fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio, variacion_diaria_pct
        FROM (
            SELECT fecha_actualizacion, moneda_base, moneda_destino, tasa_cambio, variacion_diaria_pct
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