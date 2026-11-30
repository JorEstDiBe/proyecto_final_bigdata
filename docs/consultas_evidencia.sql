-- Fase 6 de CRISP DM. Consultas de evidencia en PostgreSQL.
-- El pipeline las corre solo y guarda la salida en la carpeta de evidencias de cada corrida.
-- El comentario que va antes de cada consulta es su título.

-- Filas por tabla de la capa plata.
SELECT 'silver.establecimientos' AS tabla, COUNT(*) AS filas FROM silver.establecimientos
UNION ALL SELECT 'silver.inspecciones', COUNT(*) FROM silver.inspecciones
UNION ALL SELECT 'silver.violaciones', COUNT(*) FROM silver.violaciones;

-- Tamaño en disco de cada tabla con sus índices.
SELECT schemaname || '.' || relname AS tabla,
       pg_size_pretty(pg_total_relation_size(relid)) AS tamano_total
FROM pg_catalog.pg_statio_user_tables
WHERE schemaname IN ('silver', 'control')
ORDER BY pg_total_relation_size(relid) DESC;

-- Vista pivote con la tasa de falla por año y nivel de riesgo.
SELECT * FROM silver.v_tasa_falla_anio_riesgo;

-- Inspecciones con una licencia que no existe en establecimientos y debe dar 0.
SELECT COUNT(*) AS inspecciones_huerfanas
FROM silver.inspecciones i
LEFT JOIN silver.establecimientos e USING (license_id)
WHERE i.license_id IS NOT NULL AND e.license_id IS NULL;

-- Inspecciones duplicadas en la capa plata y debe dar 0.
SELECT COUNT(*) - COUNT(DISTINCT inspection_id) AS duplicados FROM silver.inspecciones;

-- Rango de fechas cargado.
SELECT MIN(fecha_inspeccion) AS primera, MAX(fecha_inspeccion) AS ultima, COUNT(*) AS inspecciones
FROM silver.inspecciones;

-- Historial de corridas del pipeline.
SELECT modo, estado, inicio, fin, duracion_seg, registros_extraidos, documentos_mongo,
       inspecciones_plata, violaciones_plata, mb_bronce, mb_plata, mb_oro
FROM control.pipeline_runs ORDER BY inicio DESC;

-- Marca de agua (carga incremental).
SELECT * FROM control.marca_agua;

-- Tiempo por tarea de la última corrida.
SELECT t.tarea, t.segundos
FROM control.tiempos_tareas t
WHERE t.run_id = (SELECT run_id FROM control.pipeline_runs ORDER BY inicio DESC LIMIT 1)
ORDER BY t.segundos DESC;

-- Chequeos de calidad de la última corrida.
SELECT c.chequeo, c.valor, c.critico, c.ok
FROM control.calidad c
WHERE c.run_id = (SELECT run_id FROM control.pipeline_runs ORDER BY inicio DESC LIMIT 1);
