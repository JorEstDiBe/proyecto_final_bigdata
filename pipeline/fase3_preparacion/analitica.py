# Fase 3 de CRISP DM. Preparación de los datos.
# Construye la capa oro con DuckDB a partir de los Parquet de la capa plata.
# DuckDB es columnar, no necesita servidor y lee los Parquet directo desde el disco.
# Con este volumen de datos cabe en una sola máquina y por eso no se usa Spark.
# Aquí salen las tablas descriptivas, las variables del modelo y la comparación de formatos.
import time

import duckdb
import pandas as pd

from pipeline import config
from pipeline.decoradores import get_directory_size


def conectar_duckdb() -> duckdb.DuckDBPyConnection:
    # Abre DuckDB en memoria con vistas sobre los Parquet de la capa plata.
    con = duckdb.connect()
    plata = config.SILVER_DIR.as_posix()
    con.execute(f"""CREATE VIEW inspecciones AS
                    SELECT * FROM read_parquet('{plata}/inspecciones/**/*.parquet', hive_partitioning = true);""")
    con.execute(f"CREATE VIEW violaciones AS SELECT * FROM read_parquet('{plata}/violaciones.parquet');")
    return con


def _guardar(con, consulta: str, nombre: str) -> int:
    # Ejecuta una consulta y guarda el resultado como Parquet en la capa oro.
    destino = (config.GOLD_DIR / f"{nombre}.parquet").as_posix()
    con.execute(f"COPY ({consulta}) TO '{destino}' (FORMAT PARQUET);")
    filas = con.execute(f"SELECT COUNT(*) FROM read_parquet('{destino}')").fetchone()[0]
    print(f"Oro: {nombre}.parquet ({filas} filas)")
    return filas


# Tasa de falla de cada mes.
SQL_TASA_MENSUAL = """
    SELECT date_trunc('month', fecha_inspeccion) AS mes, periodo,
           COUNT(*) AS evaluadas, SUM(fallo) AS fallas,
           ROUND(100.0 * AVG(fallo), 2) AS tasa_falla
    FROM inspecciones
    WHERE fallo IS NOT NULL
    GROUP BY ALL ORDER BY mes
"""

# Tasa de falla por varias dimensiones en una sola tabla larga unida con UNION ALL.
SQL_TASA_CATEGORIA = """
    SELECT 'Tipo de establecimiento' AS dimension, tipo_establecimiento AS categoria, periodo,
           COUNT(*) AS evaluadas, SUM(fallo) AS fallas, ROUND(100.0 * AVG(fallo), 2) AS tasa_falla
    FROM inspecciones WHERE fallo IS NOT NULL GROUP BY ALL
    UNION ALL
    SELECT 'Nivel de riesgo', COALESCE('Riesgo ' || CAST(riesgo AS VARCHAR), 'Sin dato'), periodo,
           COUNT(*), SUM(fallo), ROUND(100.0 * AVG(fallo), 2)
    FROM inspecciones WHERE fallo IS NOT NULL GROUP BY ALL
    UNION ALL
    SELECT 'Tipo de inspección', tipo_inspeccion, periodo,
           COUNT(*), SUM(fallo), ROUND(100.0 * AVG(fallo), 2)
    FROM inspecciones WHERE fallo IS NOT NULL GROUP BY ALL
    UNION ALL
    SELECT 'Reinspección', CASE WHEN reinspeccion THEN 'Sí' ELSE 'No' END, periodo,
           COUNT(*), SUM(fallo), ROUND(100.0 * AVG(fallo), 2)
    FROM inspecciones WHERE fallo IS NOT NULL GROUP BY ALL
"""

# Tasa de falla por área comunitaria.
SQL_TASA_AREA = """
    SELECT area_comunitaria, periodo,
           COUNT(*) AS evaluadas, SUM(fallo) AS fallas, ROUND(100.0 * AVG(fallo), 2) AS tasa_falla
    FROM inspecciones
    WHERE fallo IS NOT NULL AND area_comunitaria <> 'SIN AREA'
    GROUP BY ALL
"""

# Cantidad de inspecciones por resultado.
SQL_RESULTADOS = """
    SELECT resultado, periodo, COUNT(*) AS inspecciones
    FROM inspecciones GROUP BY ALL ORDER BY inspecciones DESC
"""

# Violaciones más frecuentes y qué tanto aparecen en inspecciones fallidas.
SQL_TOP_VIOLACIONES = """
    SELECT v.periodo, v.numero, v.descripcion,
           COUNT(*) AS veces,
           SUM(i.fallo) AS veces_en_fallidas,
           ROUND(100.0 * AVG(i.fallo), 2) AS pct_inspecciones_fallidas,
           mode(v.gravedad) AS gravedad
    FROM violaciones v JOIN inspecciones i USING (inspection_id)
    WHERE i.fallo IS NOT NULL
    GROUP BY v.periodo, v.numero, v.descripcion
    ORDER BY veces DESC
"""

# Variables del modelo calculadas con funciones de ventana.
# La ventana previas solo mira las inspecciones anteriores del mismo establecimiento.
# Así ninguna variable usa información que no se conocía el día de la inspección.
SQL_FEATURES = """
    SELECT inspection_id, license_id, fecha_inspeccion, fallo,
           tipo_establecimiento, riesgo, tipo_inspeccion, reinspeccion, area_comunitaria, mes,
           COUNT(*)            OVER previas AS inspecciones_previas,
           COALESCE(SUM(fallo) OVER previas, 0) AS fallas_previas,
           AVG(fallo)          OVER previas AS tasa_falla_previa,
           LAG(fallo)          OVER orden   AS fallo_anterior,
           LAG(n_violaciones)  OVER orden   AS violaciones_anteriores,
           date_diff('day', LAG(fecha_inspeccion) OVER orden, fecha_inspeccion) AS dias_desde_ultima,
           date_diff('day', MIN(fecha_inspeccion) OVER orden, fecha_inspeccion) AS dias_en_historico
    FROM inspecciones
    WHERE license_id IS NOT NULL AND fallo IS NOT NULL
    WINDOW orden   AS (PARTITION BY license_id ORDER BY fecha_inspeccion, inspection_id),
           previas AS (PARTITION BY license_id ORDER BY fecha_inspeccion, inspection_id
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
"""

# Estado actual de cada establecimiento que sirve para el ranking de prioridad.
# Se dejan por fuera los establecimientos cuya última visita fue Out of Business.
SQL_ESTADO_ESTABLECIMIENTOS = """
    WITH evaluadas AS (
        SELECT * FROM inspecciones WHERE license_id IS NOT NULL AND fallo IS NOT NULL
    ),
    ultima AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY license_id
                                     ORDER BY fecha_inspeccion DESC, inspection_id DESC) AS rn
        FROM evaluadas
    ),
    historial AS (
        SELECT license_id, COUNT(*) AS inspecciones_previas, SUM(fallo) AS fallas_previas,
               MIN(fecha_inspeccion) AS primera_inspeccion
        FROM evaluadas GROUP BY license_id
    ),
    cerrados AS (
        SELECT license_id FROM (
            SELECT license_id, resultado,
                   ROW_NUMBER() OVER (PARTITION BY license_id ORDER BY fecha_inspeccion DESC) AS rn
            FROM inspecciones WHERE license_id IS NOT NULL)
        WHERE rn = 1 AND resultado = 'Out of Business'
    )
    SELECT u.license_id, u.nombre, u.direccion, u.tipo_establecimiento, u.riesgo, u.area_comunitaria,
           u.latitud, u.longitud,
           h.inspecciones_previas, h.fallas_previas,
           h.fallas_previas / h.inspecciones_previas AS tasa_falla_previa,
           u.fallo AS fallo_anterior, u.n_violaciones AS violaciones_anteriores,
           u.fecha_inspeccion AS ultima_inspeccion, h.primera_inspeccion
    FROM ultima u JOIN historial h USING (license_id)
    WHERE u.rn = 1 AND u.license_id NOT IN (SELECT license_id FROM cerrados)
"""


def comparar_formatos(con) -> None:
    # Guarda el mismo contenido en CSV, JSON y Parquet.
    # Compara el tamaño en disco y el tiempo de una misma consulta con DuckDB.
    tmp = config.GOLD_DIR / "_comparacion"
    tmp.mkdir(exist_ok=True)
    rutas = {"CSV": tmp / "inspecciones.csv", "JSON": tmp / "inspecciones.json",
             "Parquet": tmp / "inspecciones.parquet"}
    con.execute(f"COPY inspecciones TO '{rutas['CSV'].as_posix()}' (HEADER, DELIMITER ',');")
    con.execute(f"COPY inspecciones TO '{rutas['JSON'].as_posix()}' (FORMAT JSON);")
    con.execute(f"COPY inspecciones TO '{rutas['Parquet'].as_posix()}' (FORMAT PARQUET);")

    lectores = {"CSV": "read_csv_auto", "JSON": "read_json_auto", "Parquet": "read_parquet"}
    filas = []
    for formato, ruta in rutas.items():
        inicio = time.perf_counter()
        con.execute(f"SELECT tipo_establecimiento, AVG(fallo) FROM {lectores[formato]}('{ruta.as_posix()}') "
                    f"GROUP BY 1").fetchall()
        filas.append({"formato": formato,
                      "mb": round(ruta.stat().st_size / 1024 ** 2, 2),
                      "segundos_consulta": round(time.perf_counter() - inicio, 3)})
        ruta.unlink()
    tmp.rmdir()
    pd.DataFrame(filas).to_parquet(config.GOLD_DIR / "comparacion_formatos.parquet", index=False)
    print("Oro: comparacion_formatos.parquet", filas)


def construir_oro() -> dict:
    # Construye todas las tablas de la capa oro y devuelve cuántas filas tiene cada una.
    con = conectar_duckdb()
    try:
        resumen = {
            "tasa_falla_mensual": _guardar(con, SQL_TASA_MENSUAL, "tasa_falla_mensual"),
            "tasa_falla_categoria": _guardar(con, SQL_TASA_CATEGORIA, "tasa_falla_categoria"),
            "tasa_falla_area": _guardar(con, SQL_TASA_AREA, "tasa_falla_area"),
            "resultados": _guardar(con, SQL_RESULTADOS, "resultados"),
            "top_violaciones": _guardar(con, SQL_TOP_VIOLACIONES, "top_violaciones"),
            "features_modelo": _guardar(con, SQL_FEATURES, "features_modelo"),
            "estado_establecimientos": _guardar(con, SQL_ESTADO_ESTABLECIMIENTOS, "estado_establecimientos"),
        }
        comparar_formatos(con)
        return resumen
    finally:
        con.close()


def tamano_capas_mb() -> dict:
    # Calcula el tamaño en MB de cada capa para la tabla de observabilidad.
    return {f"mb_{nombre}": round(get_directory_size(carpeta) / 1024 ** 2, 2)
            for nombre, carpeta in [("bronce", config.BRONZE_DIR), ("plata", config.SILVER_DIR),
                                    ("oro", config.GOLD_DIR)]}
