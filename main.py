import argparse

from src.etl.extractor import extraer_historico
from src.etl.procesador import procesar_silver, procesar_gold
from src.etl.loader import (
    obtener_fechas_bronze,
    cargar_bronze,
    leer_bronze,
    cargar_silver,
    leer_silver,
    cargar_gold,
)


def ejecutar_pipeline(dias_ventana=30, reprocesar=False):
    if reprocesar:
        print("🚀 Iniciando reprocesado Medallion desde Bronze (Bronze -> Silver -> Gold)...\n")
        print(">>> 1. CAPA BRONZE (Lectura histórica local)")
        df_raw = leer_bronze()
        if df_raw is None or df_raw.empty:
            print("❌ Reprocesado abortado: no hay datos en Bronze.")
            return
        print(f"📦 {len(df_raw)} registros recuperados de Bronze.")
        print("-" * 50)
    else:
        print(f"🚀 Iniciando Pipeline Medallion [VENTANA MÓVIL: {dias_ventana} días] (Bronze -> Silver -> Gold)...\n")
        print(">>> 1. CAPA BRONZE")
        df_raw = extraer_historico(dias=dias_ventana)
        if df_raw is None or df_raw.empty:
            print("❌ Pipeline abortado en Bronze: sin datos de origen.")
            return

        fechas_api = set(df_raw["fecha_actualizacion"].unique())
        fechas_bd = obtener_fechas_bronze(min(fechas_api))
        fechas_faltantes = sorted(fechas_api - fechas_bd)

        if fechas_faltantes:
            print(f"🔎 Auditoría mensual: {len(fechas_faltantes)} días faltantes detectados ({fechas_faltantes[0]} -> {fechas_faltantes[-1]}).")
        else:
            print(f"🔎 Auditoría mensual: histórico completo. Actualizando última fecha disponible ({max(fechas_api)}).")

        if not cargar_bronze(df_raw):
            print("❌ Pipeline abortado en Bronze.")
            return
        print("-" * 50)

    # --- CAPA SILVER (Limpieza, tipado y deduplicación - 29 divisas) ---
    print(">>> 2. CAPA SILVER")
    df_silver = procesar_silver(df_raw)
    if df_silver is None or not cargar_silver(df_silver):
        print("❌ Pipeline abortado en Silver.")
        return
    print("-" * 50)

    # --- CAPA GOLD (Métricas financieras - 4 divisas estratégicas) ---
    print(">>> 3. CAPA GOLD")
    df_silver_hist = leer_silver()
    df_gold = procesar_gold(df_silver_hist)
    if df_gold is None or not cargar_gold(df_gold):
        print("❌ Pipeline abortado en Gold.")
        return

    print("\n✅ Pipeline Medallion completado con éxito.")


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