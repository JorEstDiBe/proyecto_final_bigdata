"""
ORQUESTACIÓN CON PREFECT (Sesión 3).

Flujo completo:  API -> Bronce (NDJSON + MongoDB) -> Plata (Parquet + PostgreSQL)
                 -> Oro (DuckDB) -> Modelo -> Artefactos y tablas de control.

Uso:
    python -m pipeline.flujo                     # corre una vez (modo auto)
    python -m pipeline.flujo --modo completa     # fuerza la carga completa
    python -m pipeline.flujo --programar         # lo deja programado todos los días a las 6 a. m.
"""
import argparse
import uuid
from datetime import datetime

import pandas as pd
from prefect import flow, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.cache_policies import NONE
from prefect.runtime import flow_run
from prefect.schedules import Cron

from pipeline import config
from pipeline.analitica import construir_oro, tamano_capas_mb
from pipeline.carga_mongo import cargar_ndjson_a_mongo, leer_inspecciones_mongo
from pipeline.carga_postgres import (actualizar_marca_agua, cargar_plata, crear_esquema,
                                     leer_marca_agua, registrar_corrida)
from pipeline.decoradores import TIEMPOS_TAREAS, obtener_logger, reporte_tamano, timing_decorator
from pipeline.extraccion import descargar_areas_comunitarias, extraer_inspecciones
from pipeline.modelo import entrenar_y_evaluar
from pipeline.transformacion import guardar_plata, revisar_criticos, transformar, validar_calidad

# Recordatorio Sesión 3: @task va ARRIBA de nuestros decoradores.
# cache_policy=NONE en las tareas que reciben DataFrames (no tiene sentido cachearlos).


@task(name="Preparar infraestructura", retries=2, retry_delay_seconds=10)
@timing_decorator
def preparar_infraestructura() -> None:
    config.crear_carpetas()
    crear_esquema()
    if not config.AREAS_GEOJSON.exists():
        descargar_areas_comunitarias()


@task(name="Decidir modo de carga")
def decidir_modo(modo: str) -> str | None:
    """Devuelve la fecha 'desde' para la extracción (None = carga completa)."""
    logger = obtener_logger()
    marca = leer_marca_agua()
    if modo == "completa" or (modo == "auto" and marca is None):
        logger.info("Modo COMPLETA: se descarga todo el histórico")
        return None
    if marca is None:
        raise ValueError("Modo incremental sin marca de agua: corra primero una carga completa")
    # >= la última fecha: se vuelve a pedir ese día por si llegaron registros tarde (el upsert evita duplicados)
    logger.info(f"Modo INCREMENTAL desde {marca}")
    return marca.isoformat()


@task(name="Extraer de la API (bronce)", retries=3, retry_delay_seconds=[10, 30, 60])
@timing_decorator
@reporte_tamano(config.BRONZE_DIR)
def extraer(desde: str | None) -> list:
    return extraer_inspecciones(desde)


@task(name="Cargar a MongoDB (bronce)", retries=2, retry_delay_seconds=15)
@timing_decorator
def cargar_mongo(archivos: list) -> int:
    return cargar_ndjson_a_mongo(archivos)


@task(name="Leer bronce desde MongoDB", cache_policy=NONE)
@timing_decorator
def leer_bronce() -> pd.DataFrame:
    return leer_inspecciones_mongo()


@task(name="Transformar (plata)", cache_policy=NONE)
@timing_decorator
def transformar_plata(crudo: pd.DataFrame):
    return transformar(crudo)


@task(name="Validar calidad", cache_policy=NONE)
@timing_decorator
def validar(crudo: pd.DataFrame, inspecciones: pd.DataFrame, violaciones: pd.DataFrame) -> list[dict]:
    return validar_calidad(crudo, inspecciones, violaciones)


@task(name="Guardar plata en Parquet", cache_policy=NONE)
@timing_decorator
@reporte_tamano(config.SILVER_DIR)
def guardar_parquet(inspecciones, violaciones, establecimientos) -> None:
    guardar_plata(inspecciones, violaciones, establecimientos)


@task(name="Cargar plata a PostgreSQL", retries=2, retry_delay_seconds=15, cache_policy=NONE)
@timing_decorator
def cargar_postgres(inspecciones, violaciones, establecimientos) -> None:
    cargar_plata(inspecciones, violaciones, establecimientos)


@task(name="Analítica con DuckDB (oro)")
@timing_decorator
@reporte_tamano(config.GOLD_DIR)
def analitica() -> dict:
    return construir_oro()


@task(name="Entrenar y evaluar modelos", cache_policy=NONE)
@timing_decorator
def modelar() -> dict:
    return entrenar_y_evaluar()


@task(name="Publicar artefactos", cache_policy=NONE)
def publicar_artefactos(corrida: dict, calidad: list[dict], resultado_modelo: dict | None) -> None:
    """Resumen visible en la pestaña Artifacts de la UI de Prefect."""
    resumen = f"""# Corrida {corrida['run_id'][:8]} — modo {corrida['modo']}

| Indicador | Valor |
|---|---|
| Registros extraídos de la API | {corrida['registros_extraidos']:,} |
| Documentos escritos en MongoDB | {corrida['documentos_mongo']:,} |
| Inspecciones en plata | {corrida['inspecciones_plata']:,} |
| Violaciones en plata | {corrida['violaciones_plata']:,} |
| Tamaño bronce / plata / oro (MB) | {corrida['mb_bronce']} / {corrida['mb_plata']} / {corrida['mb_oro']} |
| Mejor modelo | {resultado_modelo['mejor_modelo'] if resultado_modelo else 'no se entrenó'} |
"""
    create_markdown_artifact(key="resumen-corrida", markdown=resumen, description="Resumen de la corrida")
    create_table_artifact(key="calidad-datos", table=calidad, description="Chequeos de calidad de datos")
    if resultado_modelo:
        metricas = resultado_modelo["metricas"][["modelo", "roc_auc", "pr_auc", "precision", "recall",
                                                 "captura_top20"]]
        create_table_artifact(key="metricas-modelos", table=metricas.to_dict(orient="records"),
                              description="Comparación de modelos en el periodo de prueba")


@flow(name="inspecciones-chicago", log_prints=True)
def flujo_inspecciones(modo: str = "auto", entrenar_modelo: bool = True) -> dict:
    """Flujo principal. modo: 'auto' (completa si es la primera vez), 'completa' o 'incremental'."""
    logger = obtener_logger()
    TIEMPOS_TAREAS.clear()
    corrida = {"run_id": str(flow_run.id or uuid.uuid4()), "modo": modo, "estado": "RUNNING",
               "inicio": datetime.now(), "registros_extraidos": 0, "documentos_mongo": 0,
               "inspecciones_plata": 0, "violaciones_plata": 0}
    calidad: list[dict] = []
    resultado_modelo = None

    try:
        # 1. Infraestructura y modo de carga
        preparar_infraestructura()
        desde = decidir_modo(modo)
        corrida["modo"] = "completa" if desde is None else "incremental"

        # 2. BRONCE: API -> NDJSON -> MongoDB
        archivos = extraer(desde)
        corrida["registros_extraidos"] = sum(1 for a in archivos for _ in open(a, encoding="utf-8"))
        corrida["documentos_mongo"] = cargar_mongo(archivos)

        # 3. PLATA: MongoDB -> limpieza -> calidad -> Parquet + PostgreSQL
        crudo = leer_bronce()
        inspecciones, violaciones, establecimientos = transformar_plata(crudo)
        calidad = validar(crudo, inspecciones, violaciones)
        revisar_criticos(calidad)
        guardar_parquet(inspecciones, violaciones, establecimientos)
        cargar_postgres(inspecciones, violaciones, establecimientos)
        corrida["inspecciones_plata"] = len(inspecciones)
        corrida["violaciones_plata"] = len(violaciones)

        # 4. ORO: analítica con DuckDB y modelo predictivo
        analitica()
        if entrenar_modelo:
            resultado_modelo = modelar()

        # 5. La marca de agua solo avanza si TODO salió bien (punto de reinicio seguro)
        actualizar_marca_agua(inspecciones["fecha_inspeccion"].max().date())
        corrida["estado"] = "COMPLETED"
        logger.info("✓ Pipeline terminado correctamente")

    except Exception as e:
        corrida["estado"] = "FAILED"
        corrida["error"] = str(e)[:500]
        logger.error(f"✗ El pipeline falló: {e}")
        raise

    finally:
        # 6. Observabilidad: se registra la corrida aunque haya fallado
        corrida["fin"] = datetime.now()
        corrida["duracion_seg"] = round((corrida["fin"] - corrida["inicio"]).total_seconds(), 2)
        corrida.update(tamano_capas_mb())
        registrar_corrida(corrida, TIEMPOS_TAREAS, calidad)
        if corrida["estado"] == "COMPLETED":
            publicar_artefactos(corrida, calidad, resultado_modelo)

    return {"estado": corrida["estado"], "inspecciones": corrida["inspecciones_plata"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pipeline de inspecciones de alimentos de Chicago")
    parser.add_argument("--modo", default="auto", choices=["auto", "completa", "incremental"])
    parser.add_argument("--sin-modelo", action="store_true", help="No entrenar el modelo en esta corrida")
    parser.add_argument("--programar", action="store_true",
                        help="Crea un deployment que corre todos los días a las 6:00 a. m.")
    args = parser.parse_args()

    if args.programar:
        flujo_inspecciones.serve(name="inspecciones-diarias",
                                 schedule=Cron("0 6 * * *", timezone="America/Bogota"),
                                 parameters={"modo": "auto", "entrenar_modelo": not args.sin_modelo})
    else:
        flujo_inspecciones(modo=args.modo, entrenar_modelo=not args.sin_modelo)