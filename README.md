# Proyecto final Herramientas de Big Data: Inspecciones de alimentos de Chicago

**Pregunta:** ¿Qué establecimientos de Chicago tienen más probabilidad de fallar su próxima inspección sanitaria, y qué factores lo explican?

Este proyecto construye un pipeline de Big Data. Descarga todas las inspecciones del portal de datos abiertos de Chicago (desde 2010) y las guarda en un *lakehouse* de tres capas: bronce, plata y oro. Las analiza con DuckDB y entrena un modelo que ordena los establecimientos por riesgo de falla. Prefect orquesta y monitorea todo, y los resultados se ven en un dashboard de Streamlit.

```
 API SODA (JSON)            BRONCE                    PLATA                        ORO                  CONSUMO
 data.cityofchicago  --->  NDJSON (staging)  --->  Parquet por año      --->  DuckDB (SQL, ventanas) ---> Streamlit
 4ijn-s7e5                 MongoDB (JSON crudo)    PostgreSQL (modelo         Parquet analíticos
                           índice 2dsphere         relacional, FK)            Modelo (scikit-learn)
                                     \___________________ Prefect: tareas, reintentos, logs, artefactos, cron ____/
                                                          PostgreSQL control.*: corridas, tiempos, calidad
```

## Metodología: CRISP-DM

El proyecto sigue CRISP-DM (Cross-Industry Standard Process for Data Mining). El código está organizado en una carpeta por fase, y el flujo de Prefect (`pipeline/flujo.py`) recorre las fases en orden. Cada tarea lleva el número de su fase en el nombre, así que en la UI de Prefect se ve en qué fase va la corrida.

| Fase de CRISP-DM | Carpeta | Qué hace | Tareas de Prefect |
|---|---|---|---|
| 1. Comprensión del negocio | `pipeline/fase1_negocio/` | Pregunta, variable objetivo (`fallo`) y regla actual de la ciudad (prioridad por nivel de riesgo), que es la línea base | Se registra al inicio de cada corrida |
| 2. Comprensión de los datos | `pipeline/fase2_datos/` | Extracción de la API a NDJSON, carga del JSON crudo a MongoDB (bronce) y chequeos de calidad | `Fase 2 Extraer`, `Fase 2 Cargar a MongoDB`, `Fase 2 Leer bronce`, `Fase 2 Validar calidad` |
| 3. Preparación de los datos | `pipeline/fase3_preparacion/` | Limpieza, violaciones en formato largo, áreas comunitarias, plata en Parquet y PostgreSQL, oro y variables del modelo con DuckDB | `Fase 3 Transformar`, `Fase 3 Guardar plata en Parquet`, `Fase 3 Cargar plata a PostgreSQL`, `Fase 3 Analítica con DuckDB` |
| 4. Modelado | `pipeline/fase4_modelado/` | Partición temporal y entrenamiento de regresión logística, Random Forest y Gradient Boosting | `Fase 4 Entrenar modelos` |
| 5. Evaluación | `pipeline/fase5_evaluacion/` | Comparación contra la regla actual con ROC-AUC, PR-AUC y captura del top 20 %, elección del mejor modelo e importancia de variables | `Fase 5 Evaluar modelos` |
| 6. Despliegue | `pipeline/fase6_despliegue/` y `dashboard/` | Ranking de prioridad, artefactos, evidencias, ejecución diaria programada y dashboard | `Fase 6 Generar ranking`, `Fase 6 Publicar artefactos`, `Fase 6 Generar evidencias` |

Los archivos que están directamente en `pipeline/` son compartidos por todas las fases: `config.py`, `conexiones.py`, `control.py` (tablas de control), `decoradores.py` y `flujo.py` (orquestación).

## Temas del curso que cubre

| Sesión | Tema | Dónde está |
|---|---|---|
| 1 | Formatos de datos (CSV vs JSON vs Parquet) | `pipeline/fase3_preparacion/analitica.py` → `comparar_formatos` y pestaña *Observabilidad* |
| 2 | Docker, PostgreSQL (modelo relacional, ACID, `COPY`) y DuckDB (OLAP) | `docker-compose.yml`, `sql/01_esquema.sql`, `pipeline/fase3_preparacion/carga_postgres.py`, `pipeline/fase3_preparacion/analitica.py` |
| 3 | CRISP-DM, pipeline con Prefect, arquitectura medallón y decoradores | Carpetas `pipeline/fase1_*` a `fase6_*`, `pipeline/flujo.py`, `pipeline/decoradores.py`, carpetas `data/bronze`, `data/silver` y `data/gold` |
| 4 | MongoDB para datos semiestructurados (JSON crudo, upsert, índice geoespacial) | `pipeline/fase2_datos/carga_mongo.py` |

## Decisiones de herramientas: Parquet sí, Polars no

**Parquet** es el formato de las capas plata y oro. Con los datos reales, el mismo contenido ocupa 11,7 MB en Parquet, 72,3 MB en CSV y 176,7 MB en JSON, y la misma consulta tarda 0,007 s contra 2,019 s y 0,458 s.

**Polars** se evaluó para la preparación de datos, que hoy se hace con pandas. Se midió el paso más pesado, separar el texto de violaciones en un millón de filas: Polars lo hace unas 2 veces más rápido, lo que ahorra unos 5 segundos en una corrida completa de unos 11 minutos (menos del 1 %). Las agregaciones pesadas ya las hace DuckDB, que también es columnar y lee el Parquet directo. Por eso el pipeline no usa Polars: sería una tercera librería para el mismo trabajo sin una ganancia que se note, con el mismo criterio con el que no se usó Spark. La medición se puede repetir con los datos reales:

```bash
docker compose exec pipeline python -m pipeline.fase3_preparacion.comparacion_polars
```

El resultado queda en `evidencias/comparacion_pandas_polars.csv`.

## Resultados principales (corrida con datos reales, 30-nov-2026)

**Volumen procesado:** 319.105 inspecciones, 1.032.368 violaciones y 49.423 establecimientos.

| Corrida | Registros descargados | Duración |
|---|---|---|
| Carga completa | 319.105 | 678 s |
| Carga incremental (marca de agua) | 4 | 189 s |

**Tamaño de las capas:** bronce 430 MB → plata 98 MB → oro 7 MB.

**Mismo contenido (todas las inspecciones) en tres formatos:**

| Formato | Tamaño | Consulta con DuckDB |
|---|---|---|
| JSON | 176,7 MB | 0,458 s |
| CSV | 72,3 MB | 2,019 s |
| **Parquet** | **11,7 MB** | **0,007 s** |

**Modelo predictivo.** Se entrena con las inspecciones de jul-2018 a dic-2024 (93.874) y se prueba con las de ene-2025 a nov-2026 (28.497). La tasa de falla en el periodo de prueba es 21,2 %.

| Modelo | ROC-AUC | PR-AUC | Fallas encontradas revisando el 20 % de mayor riesgo |
|---|---|---|---|
| Regla actual (nivel de riesgo) | 0,498 | 0,211 | 19,4 % |
| Regresión logística | 0,656 | 0,322 | 32,5 % |
| Random Forest | 0,675 | 0,341 | 33,6 % |
| **Gradient Boosting (mejor modelo)** | **0,679** | **0,347** | **34,0 %** |

Con el mismo número de inspecciones, el modelo encuentra unas 1,75 veces más fallas que la regla actual, que en la práctica no predice mejor que el azar. Las variables más importantes son los días desde la última inspección, si la visita es una reinspección, las violaciones de la inspección anterior y la tasa histórica de falla del establecimiento.

## Estructura

```
proyecto_final_bigdata/
├── docker-compose.yml      # postgres, mongo, prefect-server, pipeline, dashboard
├── Dockerfile              # una imagen de Python 3.13 para pipeline, Prefect y dashboard
├── requirements.txt
├── .env.example            # credenciales
├── .streamlit/config.toml  # tema del dashboard con la paleta de colores
├── pytest.ini
├── sql/01_esquema.sql      # esquemas silver y control en PostgreSQL
├── pipeline/
│   ├── config.py           # configuración central (lee .env)
│   ├── conexiones.py       # conexiones a PostgreSQL y MongoDB
│   ├── control.py          # marca de agua, corridas, tiempos y calidad
│   ├── decoradores.py      # timing_decorator y reporte_tamano
│   ├── flujo.py            # orquestación con Prefect de las 6 fases
│   ├── fase1_negocio/
│   │   └── negocio.py              # pregunta, variable objetivo y regla actual
│   ├── fase2_datos/
│   │   ├── extraccion.py           # API SODA con paginación -> NDJSON (bronce)
│   │   ├── carga_mongo.py          # NDJSON -> MongoDB con upsert (bronce)
│   │   └── calidad.py              # chequeos de calidad de datos
│   ├── fase3_preparacion/
│   │   ├── transformacion.py       # limpieza, violaciones y áreas comunitarias (plata)
│   │   ├── carga_postgres.py       # COPY a PostgreSQL (plata)
│   │   ├── analitica.py            # DuckDB: agregaciones y variables del modelo (oro)
│   │   └── comparacion_polars.py   # medición pandas vs Polars
│   ├── fase4_modelado/
│   │   └── modelo.py               # partición temporal y 3 modelos
│   ├── fase5_evaluacion/
│   │   └── evaluacion.py           # métricas, regla actual, mejor modelo e importancia
│   └── fase6_despliegue/
│       ├── ranking.py              # lista de prioridad de establecimientos
│       └── evidencias.py           # PNG, CSV, consultas, log y resumen de cada corrida
├── dashboard/app.py        # Streamlit (6 pestañas, una sola paleta de colores)
├── tests/test_pipeline.py  # 7 pruebas unitarias
├── docs/consultas_evidencia.sql   # consultas SQL para las evidencias
├── scripts/evidencias.*    # guarda docker ps, pytest, logs y conteo de MongoDB
└── evidencias/             # se crea sola: gráficas, tablas, logs y resumen de cada corrida
```

## Dashboard

El dashboard tiene seis pestañas: **Resumen**, **Factores de riesgo**, **Mapa**, **Modelo y prioridad**, **Establecimiento** y **Observabilidad**. Usa la misma estética de la presentación: fondo crema `#f4f1ec`, verde salvia `#6b8a68` como color principal, verde bosque `#344e37` para títulos y valores, camel `#d4a373` como acento y gris cálido `#a19a8f` para las referencias. Los títulos van en League Spartan y el texto en Open Sans (Google Fonts). El encabezado muestra las etapas del pipeline y los integrantes del equipo. El tema está en `.streamlit/config.toml` y los mismos colores están al inicio de `dashboard/app.py`.

## Cómo correrlo

Requisitos: Docker Desktop abierto (con unos 4 GB de RAM asignados) y git.

```bash
# 1. Descargar el proyecto
git clone https://github.com/JorEstDiBe/proyecto_final_bigdata.git
cd proyecto_final_bigdata

# 2. Variables de entorno  (Windows: copy .env.example .env)
cp .env.example .env

# 3. Levantar los 5 servicios: PostgreSQL, MongoDB, Prefect, pipeline programado y dashboard
docker compose up -d --build

# 4. Primera carga completa (descarga ~320 mil inspecciones; tarda unos 10-20 minutos)
docker compose exec pipeline python -m pipeline.flujo
```

Después, abrir en el navegador:
- **Dashboard:** http://localhost:8501
- **Prefect UI:** http://localhost:4200

El contenedor `pipeline` deja creado el *deployment* inspecciones-diarias, que corre todos los días a las 6:00 a. m. (hora de Colombia) en modo incremental. También se puede lanzar a mano desde la UI de Prefect (*Deployments → inspecciones-diarias → Run → Quick run*) o con:

```bash
docker compose exec pipeline python -m pipeline.flujo --modo incremental
```

| Opción del flujo | Qué hace |
|---|---|
| `python -m pipeline.flujo` | Modo `auto`: carga completa la primera vez e incremental después |
| `--modo completa` | Vuelve a descargar todo el histórico |
| `--modo incremental` | Solo lo nuevo desde la marca de agua |
| `--sin-modelo` | No reentrena el modelo en esta corrida |
| `--programar` | Crea el deployment diario (lo hace el contenedor `pipeline`) |

Para apagar todo: `docker compose down`. Los datos se conservan. Ojo: `docker compose down -v` borra las bases de datos.

### Opción sin contenedor para el código Python

```bash
docker compose up -d postgres mongo prefect-server
python -m venv .venv
.venv\Scripts\activate            # Mac/Linux: source .venv/bin/activate
pip install -r requirements.txt
python -m pipeline.flujo
streamlit run dashboard/app.py
```

## Pruebas

```bash
pytest -v
```

Son 7 pruebas unitarias. Verifican la variable objetivo y la regla actual, el parseo de violaciones y su gravedad, la limpieza (objetivo, licencias y duplicados), la normalización de tipos de establecimiento, que las variables del modelo **no tengan fuga de información** (solo usan inspecciones anteriores), la métrica de captura y los chequeos de calidad. No necesitan internet ni bases de datos.

## Evidencias de ejecución

**Automáticas.** Cada corrida del flujo termina con la tarea *Generar evidencias*, que crea `evidencias/<fecha_hora>/` en la carpeta del proyecto:

| Carpeta / archivo | Contenido |
|---|---|
| `graficas/` | PNG: tasa de falla mensual, por tipo de establecimiento, riesgo, tipo de inspección y área comunitaria, resultados, top violaciones, CSV vs JSON vs Parquet, métricas de los modelos, curvas de captura y ROC, importancia de variables, mapa de riesgo, tiempo por tarea, tamaño de las capas e historial de corridas |
| `tablas/` | CSV de esas mismas tablas (se abren en Excel) |
| `consultas/consultas_postgres.txt` | Salida de `docs/consultas_evidencia.sql` (conteos, tamaños, vista pivote, integridad, corridas, marca de agua, tiempos y calidad) |
| `consultas/mongo_resumen.json` | Documentos en MongoDB, índices y un documento crudo de ejemplo |
| `logs/pipeline.log` | Log completo de la corrida (flujo y tareas de Prefect) |
| `resumen.md` | Números de la corrida, métricas de los modelos y comparación de formatos |

Para regenerarlas sin volver a correr el pipeline:

```bash
docker compose exec pipeline python -m pipeline.fase6_despliegue.evidencias
```

**Complementarias (salidas de consola).** Con los contenedores arriba:

```bash
bash scripts/evidencias.sh                                         # Mac/Linux/Git Bash
powershell -ExecutionPolicy Bypass -File scripts\evidencias.ps1    # Windows
```

Guardan en `evidencias/manual_<fecha>/`: `docker compose ps`, `pytest -v`, los logs del contenedor `pipeline` y el conteo de MongoDB.

**Evidencias incluidas en el repositorio:**

| Carpeta | Qué prueba |
|---|---|
| `evidencias/20261130_004040/` | Carga completa en el equipo de desarrollo |
| `evidencias/20261130_023538/` | Carga completa en un segundo equipo (el proyecto se reproduce desde cero con Docker) |
| `evidencias/20261130_034839/` | Carga incremental con marca de agua (4 registros nuevos, 191 s) |
| `evidencias/20261130_035328/` | Evidencias regeneradas con el script, sin volver a correr el pipeline |
| `evidencias/manual_20261129_225317/` | `docker compose ps` (5 servicios arriba), `pytest -v` (7 de 7 pruebas pasan), logs del contenedor `pipeline` y conteo de MongoDB (319.105 documentos) |
| `evidencias/capturas/` | Capturas de Prefect y del dashboard (lista abajo) |

**Capturas de pantalla (`evidencias/capturas/`):**

| Archivo | Qué muestra |
|---|---|
| `prefect_resumen.png` | Panel de Prefect: 2 corridas y 30 tareas completadas, 0 fallidas |
| `prefect_runs.png` | Corridas completa e incremental en estado *Completed* |
| `prefect_grafo_tareas_logs.png` | Grafo de tareas por fase de CRISP-DM y logs de la corrida |
| `prefect_artifacts.png` | Artefactos `resumen-corrida`, `calidad-datos` y `metricas-modelos` |
| `prefect_deployment.png` | Deployment `inspecciones-diarias` programado todos los días a las 6:00 a. m. |
| `docker_desktop_contenedores.png` | Docker Desktop con los 5 contenedores del proyecto y sus puertos |
| `mongodb_conteo_terminal.png` | Conteo en el contenedor de MongoDB: 319.105 documentos crudos (capa bronce) |
| `dashboard_1_resumen.png` | Indicadores generales, tasa de falla mensual y resultados (desde jul-2018) |
| `dashboard_1_resumen_antes_2018.png` | La misma pestaña con el periodo anterior a jul-2018 |
| `dashboard_2_factores_riesgo.png` | Tasa de falla por tipo de establecimiento y top 10 de violaciones |
| `dashboard_3_mapa.png` | Mapa de tasa de falla por área comunitaria y establecimientos prioritarios |
| `dashboard_4_modelo_prioridad.png` | Métricas, curva de captura, ROC, importancia de variables y lista de prioridad |
| `dashboard_5_establecimiento.png` | Ficha e historial de un establecimiento con su probabilidad de falla |
| `dashboard_6_observabilidad.png` | Corridas, tiempo por tarea, tamaño de capas, calidad de datos y comparación de formatos |

## Limitaciones conocidas

- El ranking se construye por licencia, así que un mismo local con varias licencias puede aparecer más de una vez.
- La gravedad de muchas violaciones desde jul-2018 queda como "SIN CLASIFICAR", porque no siempre se puede leer la etiqueta del comentario. No afecta al modelo.

## Problemas comunes

| Síntoma | Solución |
|---|---|
| `port is already allocated` (5433, 27017, 4200 u 8501) | Hay otro contenedor o programa usando ese puerto. Deténgalo (`docker ps`) o cambie el puerto en `docker-compose.yml` |
| `ModuleNotFoundError` solo dentro de Docker | Revise mayúsculas y extensiones de los archivos y que cada carpeta `faseN_*` tenga su `__init__.py`. Windows no distingue mayúsculas, pero Linux sí. Después de cambiar archivos, reconstruya con `docker compose up -d --build` |
| `ConnectionResetError: [WinError 10054]` al terminar el flujo en Windows | Es un aviso de Windows al cerrar la conexión con el servidor de Prefect. Sale después de `Completed` y no afecta nada |
| La API responde `429` o es muy lenta | Saque un *app token* gratis en data.cityofchicago.org y póngalo en `SODA_APP_TOKEN` del `.env` |
| Los mapas salen en blanco | Los mapas base necesitan internet |
| El dashboard dice "Aún no hay datos" | Corra el paso 4 y recargue la página |
| El dashboard no muestra los colores nuevos | Revise que exista `.streamlit/config.toml` en la raíz, reconstruya con `docker compose up -d --build` y recargue con Ctrl+F5 |
| El contenedor `pipeline` se reinicia | Revise `docker compose logs pipeline` |
