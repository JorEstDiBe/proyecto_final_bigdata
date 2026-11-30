# Fase 3 de CRISP DM. Preparación de los datos.
# Compara pandas y Polars en el paso más pesado de la preparación que es separar las violaciones.
# El resultado sirve para justificar con datos reales qué librería usa el pipeline.
# Se corre a mano con el comando que aparece en el README.
import time

import pandas as pd
import polars as pl

from pipeline import config
from pipeline.fase2_datos.carga_mongo import leer_inspecciones_mongo
from pipeline.fase3_preparacion.transformacion import PATRON_VIOLACION, limpiar_inspecciones, parsear_violaciones


def parsear_violaciones_polars(inspecciones: pd.DataFrame) -> pl.DataFrame:
    # Hace la misma separación de violaciones pero con Polars.
    df = pl.from_pandas(inspecciones[["inspection_id", "periodo", "violations"]].astype({"inspection_id": "int64"}))
    return (df.drop_nulls("violations")
              .with_columns(pl.col("violations").str.split(" | ").alias("texto"))
              .explode("texto")
              .with_columns(pl.col("texto").str.extract_groups("(?s)" + PATRON_VIOLACION).alias("partes"))
              .unnest("partes")
              .drop_nulls("numero"))


def medir(funcion, datos, repeticiones: int = 3) -> tuple[float, int]:
    # Corre la función varias veces y devuelve el mejor tiempo y el número de filas.
    tiempos = []
    for _ in range(repeticiones):
        inicio = time.perf_counter()
        resultado = funcion(datos)
        tiempos.append(time.perf_counter() - inicio)
    return round(min(tiempos), 2), len(resultado)


def comparar() -> pd.DataFrame:
    # Lee los datos reales de MongoDB y mide las dos librerías con el mismo insumo.
    inspecciones = limpiar_inspecciones(leer_inspecciones_mongo())
    seg_pandas, filas_pandas = medir(parsear_violaciones, inspecciones)
    seg_polars, filas_polars = medir(parsear_violaciones_polars, inspecciones)
    tabla = pd.DataFrame([
        {"libreria": "pandas", "segundos": seg_pandas, "violaciones": filas_pandas},
        {"libreria": "polars", "segundos": seg_polars, "violaciones": filas_polars},
    ])
    tabla["inspecciones"] = len(inspecciones)
    tabla["ahorro_segundos"] = round(seg_pandas - seg_polars, 2)
    config.EVIDENCIAS_DIR.mkdir(parents=True, exist_ok=True)
    tabla.to_csv(config.EVIDENCIAS_DIR / "comparacion_pandas_polars.csv", index=False)
    print(tabla.to_string(index=False))
    return tabla


if __name__ == "__main__":
    comparar()
