# Orquestación del pipeline con Prefect.
# El flujo recorre las seis fases de CRISP DM en orden y cada tarea pertenece a una fase.
# Fase 1 Comprensión del negocio con la pregunta, la variable objetivo y la regla actual.
# Fase 2 Comprensión de los datos con la extracción, la capa bronce y la calidad.
# Fase 3 Preparación de los datos con la capa plata en Parquet y PostgreSQL y la capa oro en DuckDB.
# Fase 4 Modelado con el entrenamiento de tres modelos.
# Fase 5 Evaluación contra la regla actual de la ciudad.
# Fase 6 Despliegue con el ranking, los artefactos, las evidencias y la ejecución diaria.
# Los comandos para correrlo están en el README.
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
from pipeline.control import actualizar_marca_agua, leer_marca_agua, registrar_corrida
from pipeline.decoradores import TIEMPOS_TAREAS, obtener_logger, reporte_tamano, timing_decorator
from pipeline.fase1_negocio.negocio import PREGUNTA
from pipeline.fase2_datos.calidad import revisar_criticos, validar_calidad
from pipeline.fase2_datos.carga_mongo import cargar_ndjson_a_mongo, leer_inspecciones_mongo
from pipeline.fase2_datos.extraccion import descargar_areas_comunitarias, extraer_inspecciones
from pipeline.fase3_preparacion.analitica import construir_oro, tamano_capas_mb
from pipeline.fase3_preparacion.carga_postgres import cargar_plata, crear_esquema
from pipeline.fase3_preparacion.transformacion import guardar_plata, transformar
from pipeline.fase4_modelado.modelo import entrenar_modelos
from pipeline.fase5_evaluacion.evaluacion import evaluar_modelos
from pipeline.fase6_despliegue.evidencias import (cerrar_log_archivo, crear_carpeta_evidencias,
                                                  generar_evidencias, iniciar_log_archivo)
from pipeline.fase6_despliegue.ranking import generar_ranking

# El decorador task va arriba de nuestros decoradores.
# Las tareas que reciben DataFrames no se guardan en caché.


# Preparación de la infraestructura antes de empezar.

@task(name="Preparar infraestructura", retries=2, retry_delay_seconds=10)
@timing_decorator
def preparar_infraestructura() -> None:
    # Crea las carpetas, las tablas de PostgreSQL y descarga las áreas comunitarias.
    config.crear_carpetas()
    crear_esquema()
    if not config.AREAS_GEOJSON.exists():
        descargar_areas_comunitarias()


@task(name="Decidir modo de carga")
def decidir_modo(modo: str) -> str | None:
    # Devuelve la fecha desde la que se descarga o None para la carga completa.
    logger = obtener_logger()
    marca = leer_marca_agua()
    if modo == "completa" or (modo == "auto" and marca is None):
        logger.info("Modo COMPLETA: se descarga todo el histórico")
        return None
    if marca is None:
        raise ValueError("Modo incremental sin marca de agua: corra primero una carga completa")
    # Se vuelve a pedir el último día cargado por si llegaron registros tarde.
    logger.info(f"Modo INCREMENTAL desde {marca}")
    return marca.isoformat()


# Fase 2. Comprensión de los datos.

@task(name="Fase 2 Extraer de la API (bronce)", retries=3, retry_delay_seconds=[10, 30, 60])
@timing_decorator
@reporte_tamano(config.BRONZE_DIR)
def extraer(desde: str | None) -> list:
    # Descarga las inspecciones y las guarda como NDJSON en la capa bronce.
    return extraer_inspecciones(desde)


@task(name="Fase 2 Cargar a MongoDB (bronce)", retries=2, retry_delay_seconds=15)
@timing_decorator
def cargar_mongo(archivos: list) -> int:
    # Guarda los documentos crudos en MongoDB.
    return cargar_ndjson_a_mongo(archivos)


@task(name="Fase 2 Leer bronce desde MongoDB", cache_policy=NONE)
@timing_decorator
def leer_bronce() -> pd.DataFrame:
    # Lee los documentos crudos para empezar la preparación.
    return leer_inspecciones_mongo()


@task(name="Fase 2 Validar calidad", cache_policy=NONE)
@timing_decorator
def validar(crudo: pd.DataFrame, inspecciones: pd.DataFrame, violaciones: pd.DataFrame) -> list[dict]:
    # Revisa la calidad de los datos antes de guardarlos.
    return validar_calidad(crudo, inspecciones, violaciones)


# Fase 3. Preparación de los datos.

@task(name="Fase 3 Transformar (plata)", cache_policy=NONE)
@timing_decorator
def transformar_plata(crudo: pd.DataFrame):
    # Limpia los datos y arma las tablas de inspecciones, violaciones y establecimientos.
    return transformar(crudo)


@task(name="Fase 3 Guardar plata en Parquet", cache_policy=NONE)
@timing_decorator
@reporte_tamano(config.SILVER_DIR)
def guardar_parquet(inspecciones, violaciones, establecimientos) -> None:
    # Guarda la capa plata en Parquet particionado por año.
    guardar_plata(inspecciones, violaciones, establecimientos)


@task(name="Fase 3 Cargar plata a PostgreSQL", retries=2, retry_delay_seconds=15, cache_policy=NONE)
@timing_decorator
def cargar_postgres(inspecciones, violaciones, establecimientos) -> None:
    # Carga la capa plata en el modelo relacional de PostgreSQL.
    cargar_plata(inspecciones, violaciones, establecimientos)


@task(name="Fase 3 Analítica con DuckDB (oro)")
@timing_decorator
@reporte_tamano(config.GOLD_DIR)
def analitica() -> dict:
    # Construye las tablas descriptivas y las variables del modelo en la capa oro.
    return construir_oro()


# Fase 4. Modelado.

@task(name="Fase 4 Entrenar modelos", cache_policy=NONE)
@timing_decorator
def modelar() -> dict:
    # Entrena los tres modelos con la partición temporal.
    return entrenar_modelos()


# Fase 5. Evaluación.

@task(name="Fase 5 Evaluar modelos", cache_policy=NONE)
@timing_decorator
def evaluar(resultado_modelado: dict) -> dict:
    # Compara los modelos contra la regla actual y escoge el mejor.
    return evaluar_modelos(resultado_modelado)


# Fase 6. Despliegue.

@task(name="Fase 6 Generar ranking de prioridad", cache_policy=NONE)
@timing_decorator
def desplegar_ranking(resultado_evaluacion: dict) -> int:
    # Ordena los establecimientos activos según la probabilidad de falla.
    return len(generar_ranking(resultado_evaluacion["modelo"]))


@task(name="Fase 6 Publicar artefactos", cache_policy=NONE)
def publicar_artefactos(corrida: dict, calidad: list[dict], resultado_modelo: dict | None) -> None:
    # Publica el resumen de la corrida en la pestaña Artifacts de Prefect.
    resumen = f"""# Corrida {corrida['run_id'][:8]} — modo {corrida['modo']}

**Pregunta:** {PREGUNTA}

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


@task(name="Fase 6 Generar evidencias", cache_policy=NONE)
@timing_decorator
def evidencias(carpeta, corrida: dict) -> str:
    # Guarda gráficas, tablas, consultas y el resumen de la corrida en la carpeta evidencias.
    return str(generar_evidencias(carpeta, corrida))


# Flujo principal que recorre las fases de CRISP DM.

@flow(name="inspecciones-chicago", log_prints=True)
def flujo_inspecciones(modo: str = "auto", entrenar_modelo: bool = True) -> dict:
    # El modo auto hace la carga completa la primera vez y después la incremental.
    logger = obtener_logger()
    TIEMPOS_TAREAS.clear()
    corrida = {"run_id": str(flow_run.id or uuid.uuid4()), "modo": modo, "estado": "RUNNING",
               "inicio": datetime.now(), "registros_extraidos": 0, "documentos_mongo": 0,
               "inspecciones_plata": 0, "violaciones_plata": 0}
    calidad: list[dict] = []
    resultado_modelo = None

    # Cada corrida tiene su carpeta de evidencias y su propio archivo de log.
    carpeta_evidencias = crear_carpeta_evidencias()
    log_archivo = iniciar_log_archivo(carpeta_evidencias)

    try:
        # Fase 1. Comprensión del negocio.
        # La pregunta y la variable objetivo se definen en fase1_negocio y guían todo el flujo.
        logger.info(f"Pregunta del proyecto: {PREGUNTA}")
        preparar_infraestructura()
        desde = decidir_modo(modo)
        corrida["modo"] = "completa" if desde is None else "incremental"

        # Fase 2. Comprensión de los datos.
        # Se descargan los datos de la API y se guardan crudos en NDJSON y en MongoDB.
        archivos = extraer(desde)
        corrida["registros_extraidos"] = sum(1 for a in archivos for _ in open(a, encoding="utf-8"))
        corrida["documentos_mongo"] = cargar_mongo(archivos)
        crudo = leer_bronce()

        # Fase 3. Preparación de los datos.
        # Se limpian los datos y se guarda la capa plata.
        # La calidad se revisa con los chequeos de la fase 2 sobre los datos ya limpios.
        inspecciones, violaciones, establecimientos = transformar_plata(crudo)
        calidad = validar(crudo, inspecciones, violaciones)
        revisar_criticos(calidad)
        guardar_parquet(inspecciones, violaciones, establecimientos)
        cargar_postgres(inspecciones, violaciones, establecimientos)
        corrida["inspecciones_plata"] = len(inspecciones)
        corrida["violaciones_plata"] = len(violaciones)
        # Con DuckDB se arman las tablas analíticas y las variables del modelo en la capa oro.
        analitica()

        if entrenar_modelo:
            # Fase 4. Modelado.
            resultado_modelado = modelar()

            # Fase 5. Evaluación.
            resultado_modelo = evaluar(resultado_modelado)

            # Fase 6. Despliegue del modelo con la lista de prioridad.
            desplegar_ranking(resultado_modelo)

        # La marca de agua solo avanza si todo salió bien.
        actualizar_marca_agua(inspecciones["fecha_inspeccion"].max().date())
        corrida["estado"] = "COMPLETED"
        logger.info("Pipeline terminado correctamente")

    except Exception as e:
        corrida["estado"] = "FAILED"
        corrida["error"] = str(e)[:500]
        logger.error(f"El pipeline falló: {e}")
        raise

    finally:
        # Fase 6. Despliegue y observabilidad.
        # La corrida se registra aunque haya fallado.
        corrida["fin"] = datetime.now()
        corrida["duracion_seg"] = round((corrida["fin"] - corrida["inicio"]).total_seconds(), 2)
        corrida.update(tamano_capas_mb())
        registrar_corrida(corrida, TIEMPOS_TAREAS, calidad)
        if corrida["estado"] == "COMPLETED":
            publicar_artefactos(corrida, calidad, resultado_modelo)
        # Las evidencias se guardan también cuando la corrida falla.
        try:
            evidencias(carpeta_evidencias, corrida)
        except Exception as e:
            logger.warning(f"No se pudieron generar todas las evidencias: {e}")
        cerrar_log_archivo(log_archivo)

    return {"estado": corrida["estado"], "inspecciones": corrida["inspecciones_plata"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pipeline de inspecciones de alimentos de Chicago")
    parser.add_argument("--modo", default="auto", choices=["auto", "completa", "incremental"])
    parser.add_argument("--sin-modelo", action="store_true", help="No entrenar el modelo en esta corrida")
    parser.add_argument("--programar", action="store_true",
                        help="Crea un deployment que corre todos los días a las 6:00 a. m.")
    args = parser.parse_args()

    if args.programar:
        # Fase 6. Despliegue con la ejecución programada todos los días a las 6 de la mañana.
        flujo_inspecciones.serve(name="inspecciones-diarias",
                                 schedule=Cron("0 6 * * *", timezone="America/Bogota"),
                                 parameters={"modo": "auto", "entrenar_modelo": not args.sin_modelo})
    else:
        flujo_inspecciones(modo=args.modo, entrenar_modelo=not args.sin_modelo)
