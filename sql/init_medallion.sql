-- Inicialización de Arquitectura Medallion (Bronze, Silver, Gold)
-- Ejecución: psql -d divisas_bce -U sergio_app -f sql/init_medallion.sql

-- 1. Esquemas
CREATE SCHEMA IF NOT EXISTS bronze AUTHORIZATION sergio_app;
CREATE SCHEMA IF NOT EXISTS silver AUTHORIZATION sergio_app;
CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION sergio_app;

-- 2. Capa Bronze (Ingesta cruda - 29 divisas)
CREATE TABLE IF NOT EXISTS bronze.tipos_cambio_raw (
    fecha_actualizacion DATE NOT NULL,
    moneda_base VARCHAR(3) NOT NULL,
    moneda_destino VARCHAR(3) NOT NULL,
    tasa_cambio NUMERIC(12, 6) NOT NULL,
    fecha_ingesta TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (fecha_actualizacion, moneda_destino)
);

-- 3. Capa Silver (Limpieza, tipado y deduplicación - 29 divisas con 6 decimales)
CREATE TABLE IF NOT EXISTS silver.tipos_cambio_limpio (
    fecha_actualizacion DATE NOT NULL,
    moneda_base VARCHAR(3) NOT NULL,
    moneda_destino VARCHAR(3) NOT NULL,
    tasa_cambio NUMERIC(12, 6) NOT NULL,
    PRIMARY KEY (fecha_actualizacion, moneda_destino)
);

-- 4. Capa Gold (Métricas financieras y Serving - 4 divisas estratégicas)
CREATE TABLE IF NOT EXISTS gold.resumen_divisas (
    fecha_actualizacion DATE NOT NULL,
    moneda_base VARCHAR(3) NOT NULL,
    moneda_destino VARCHAR(3) NOT NULL,
    tasa_cambio NUMERIC(12, 4) NOT NULL,
    variacion_diaria_pct NUMERIC(6, 2),
    media_movil_7d NUMERIC(12, 4),
    media_movil_30d NUMERIC(12, 4),
    volatilidad_30d NUMERIC(6, 2),
    PRIMARY KEY (fecha_actualizacion, moneda_destino)
);