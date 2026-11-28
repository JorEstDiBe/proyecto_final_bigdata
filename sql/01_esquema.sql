-- =====================================================================
-- Esquema relacional (capa plata + control) en PostgreSQL
-- Docker lo ejecuta automáticamente la primera vez que se crea el
-- contenedor (carpeta /docker-entrypoint-initdb.d). El pipeline también
-- lo ejecuta al iniciar, por eso todo usa IF NOT EXISTS.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS control;

-- ---------- Capa plata: modelo relacional ----------

-- Dimensión: un registro por licencia (establecimiento)
CREATE TABLE IF NOT EXISTS silver.establecimientos (
    license_id            BIGINT PRIMARY KEY,
    nombre                TEXT,
    nombre_comercial      TEXT,
    tipo_establecimiento  TEXT,
    riesgo                SMALLINT,
    direccion             TEXT,
    zip                   VARCHAR(5),
    latitud               DOUBLE PRECISION,
    longitud              DOUBLE PRECISION,
    area_comunitaria      TEXT
);

-- Hechos: un registro por inspección
CREATE TABLE IF NOT EXISTS silver.inspecciones (
    inspection_id                  BIGINT PRIMARY KEY,
    license_id                     BIGINT REFERENCES silver.establecimientos (license_id),
    nombre                         TEXT,
    nombre_comercial               TEXT,
    tipo_establecimiento           TEXT,
    tipo_establecimiento_original  TEXT,
    riesgo                         SMALLINT,
    direccion                      TEXT,
    zip                            VARCHAR(5),
    latitud                        DOUBLE PRECISION,
    longitud                       DOUBLE PRECISION,
    fecha_inspeccion               DATE NOT NULL,
    mes                            SMALLINT,
    periodo                        TEXT,
    tipo_inspeccion                TEXT,
    tipo_inspeccion_original       TEXT,
    reinspeccion                   BOOLEAN,
    resultado                      TEXT,
    fallo                          SMALLINT,
    n_violaciones                  INTEGER,
    area_comunitaria               TEXT,
    anio                           SMALLINT
);

-- Formato largo: una fila por violación encontrada en una inspección
CREATE TABLE IF NOT EXISTS silver.violaciones (
    inspection_id  BIGINT REFERENCES silver.inspecciones (inspection_id) ON DELETE CASCADE,
    periodo        TEXT,
    numero         SMALLINT,
    descripcion    TEXT,
    comentario     TEXT,
    gravedad       TEXT
);

CREATE INDEX IF NOT EXISTS idx_insp_fecha    ON silver.inspecciones (fecha_inspeccion);
CREATE INDEX IF NOT EXISTS idx_insp_licencia ON silver.inspecciones (license_id);
CREATE INDEX IF NOT EXISTS idx_viol_insp     ON silver.violaciones (inspection_id);

-- Vista pivote con CASE WHEN (como el ejemplo de pivoteo de la Sesión 2):
-- tasa de falla (%) por año y nivel de riesgo
CREATE OR REPLACE VIEW silver.v_tasa_falla_anio_riesgo AS
SELECT
    anio,
    ROUND(100.0 * AVG(CASE WHEN riesgo = 1 THEN fallo END), 1) AS riesgo_alto,
    ROUND(100.0 * AVG(CASE WHEN riesgo = 2 THEN fallo END), 1) AS riesgo_medio,
    ROUND(100.0 * AVG(CASE WHEN riesgo = 3 THEN fallo END), 1) AS riesgo_bajo,
    COUNT(*) AS inspecciones_evaluadas
FROM silver.inspecciones
WHERE fallo IS NOT NULL
GROUP BY anio
ORDER BY anio;

-- ---------- Control y observabilidad del pipeline ----------

-- Marca de agua: última fecha de inspección cargada (carga incremental)
CREATE TABLE IF NOT EXISTS control.marca_agua (
    id            SMALLINT PRIMARY KEY DEFAULT 1,
    ultima_fecha  DATE,
    actualizado   TIMESTAMP DEFAULT NOW()
);

-- Una fila por corrida del flujo de Prefect
CREATE TABLE IF NOT EXISTS control.pipeline_runs (
    run_id               TEXT PRIMARY KEY,
    modo                 TEXT,
    estado               TEXT,
    inicio               TIMESTAMP,
    fin                  TIMESTAMP,
    duracion_seg         NUMERIC,
    registros_extraidos  INTEGER,
    documentos_mongo     INTEGER,
    inspecciones_plata   INTEGER,
    violaciones_plata    INTEGER,
    mb_bronce            NUMERIC,
    mb_plata             NUMERIC,
    mb_oro               NUMERIC,
    error                TEXT
);

-- Duración de cada tarea en cada corrida (lo mide el timing_decorator)
CREATE TABLE IF NOT EXISTS control.tiempos_tareas (
    run_id    TEXT,
    tarea     TEXT,
    segundos  NUMERIC
);

-- Resultado de los chequeos de calidad de datos de cada corrida
CREATE TABLE IF NOT EXISTS control.calidad (
    run_id   TEXT,
    chequeo  TEXT,
    valor    NUMERIC,
    critico  BOOLEAN,
    ok       BOOLEAN
);