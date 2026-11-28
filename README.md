# Proyecto final Big Data Tools: inspecciones de alimentos de Chicago

**Pregunta:** ¿qué establecimientos de Chicago tienen más probabilidad de **fallar** su próxima inspección sanitaria, y qué factores lo explican?

Este proyecto construye un pipeline de Big Data con los temas del curso. Descarga todas las inspecciones del portal de datos abiertos de Chicago (desde 2010) y las guarda en un *lakehouse* de tres capas: bronce, plata y oro. Las analiza con DuckDB y entrena un modelo que ordena los establecimientos por riesgo de falla. Prefect orquesta y monitorea todo, y los resultados se ven en un dashboard de Streamlit.

```
 API SODA (JSON)            BRONCE                    PLATA                        ORO                  CONSUMO
 data.cityofchicago  --->  NDJSON (staging)  --->  Parquet por año      --->  DuckDB (SQL, ventanas) ---> Streamlit
 4ijn-s7e5                 MongoDB (JSON crudo)    PostgreSQL (modelo         Parquet analíticos
                           índice 2dsphere         relacional, FK)            Modelo (scikit-learn)
                                     \___________________ Prefect: tareas, reintentos, logs, artefactos, cron ____/
                                                          PostgreSQL control.*: corridas, tiempos, calidad
```

## Temas del curso que cubre

| Sesión | Tema | Dónde está |
|---|---|---|
| 1 | Formatos de datos (CSV vs JSON vs Parquet) | `pipeline/analitica.py` → `comparar_formatos` y pestaña *Observabilidad* |
| 2 | Docker, PostgreSQL (modelo relacional, ACID, `COPY`) y DuckDB (OLAP) | `docker-compose.yml`, `sql/01_esquema.sql`, `pipeline/carga_postgres.py`, `pipeline/analitica.py` |
| 3 | Pipeline con Prefect, arquitectura medallón y decoradores | `pipeline/flujo.py`, `pipeline/decoradores.py`, carpetas `data/bronze`, `data/silver` y `data/gold` |
| 4 | MongoDB para datos semiestructurados (JSON crudo, upsert, índice geoespacial) | `pipeline/carga_mongo.py` |

## Resultados principales (corrida con datos reales, 28-nov-2026)

**Volumen procesado:** 319.105 inspecciones, 1.032.368 violaciones y 49.423 establecimientos.

| Corrida | Registros descargados | Duración |
|---|---|---|
| Carga completa | 319.105 | 594 s (el 57 % es la descarga de la API) |
| Carga incremental (marca de agua) | 4 | 189 s |

**Tamaño de las capas:** bronce 431 MB → plata 98 MB → oro 7 MB.

**Mismo contenido (todas las inspecciones) en tres formatos:**

| Formato | Tamaño | Consulta con DuckDB |
|---|---|---|
| JSON | 176,7 MB | 0,458 s |
| CSV | 72,3 MB | 2,019 s |
| **Parquet** | **11,7 MB** | **0,007 s** |

**Modelo predictivo.** Se entrena con las inspecciones de jul-2018 a dic-2024 (93.874) y se prueba con las de ene-2025 a nov-2026 (28.497). La tasa de falla en el periodo de prueba es 21,2 %.

| Modelo | ROC-AUC | PR-AUC | Fallas encontradas revisando el 20 % de mayor riesgo |
|---|---|---|---|
| Regla actual (nivel de riesgo) | 0,498 | 0,211 | 19,5 % |
| Regresión logística | 0,656 | 0,322 | 32,5 % |
| Random Forest | 0,675 | 0,341 | 33,8 % |
| **Gradient Boosting** ⭐ | **0,677** | **0,344** | **33,7 %** |

Con el mismo número de inspecciones, el modelo encuentra **unas 1,7 veces más fallas** que la regla actual, que en la práctica no predice mejor que el azar.

## Estructura

```
proyecto_final_bigdata/
├── docker-compose.yml      # postgres, mongo, prefect-server, pipeline, dashboard
├── Dockerfile              # una imagen de Python 3.13 para pipeline, Prefect y dashboard
├── requirements.txt
├── .env.example            # credenciales (cópielo como .env)
├── pytest.ini
├── sql/01_esquema.sql      # esquemas silver y control en PostgreSQL
├── pipeline/
│   ├── config.py           # configuración central (lee .env)
│   ├── decoradores.py      # timing_decorator y reporte_tamano (Taller 3)
│   ├── extraccion.py       # API SODA con paginación -> NDJSON (bronce)
│   ├── carga_mongo.py      # NDJSON -> MongoDB con upsert (bronce)
│   ├── transformacion.py   # limpieza, violaciones, áreas comunitarias, calidad (plata)
│   ├── carga_postgres.py   # COPY a PostgreSQL + tablas de control
│   ├── analitica.py        # DuckDB: agregaciones y funciones de ventana (oro)
│   ├── modelo.py           # 3 modelos + regla actual, partición temporal, ranking
│   └── flujo.py            # flujo de Prefect (incremental + programado)
├── dashboard/app.py        # Streamlit (6 pestañas)
├── tests/test_pipeline.py  # 6 pruebas unitarias
└── docs/consultas_evidencia.sql   # consultas SQL para las evidencias
```

## Cómo correrlo

Requisitos: **Docker Desktop** abierto (con unos 4 GB de RAM asignados) y **git**.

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

El contenedor `pipeline` deja creado el *deployment* **inspecciones-diarias**, que corre todos los días a las **6:00 a. m. (hora de Colombia)** en modo incremental. También se puede lanzar a mano desde la UI de Prefect (*Deployments → inspecciones-diarias → Run → Quick run*) o con:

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

Son 6 pruebas unitarias. Verifican el parseo de violaciones y su gravedad, la limpieza (objetivo, licencias y duplicados), la normalización de tipos de establecimiento, que las variables del modelo **no tengan fuga de información** (solo usan inspecciones anteriores), la métrica de captura y los chequeos de calidad. No necesitan internet ni bases de datos.

## Evidencias de ejecución

Consultas SQL de evidencia (tamaños, vista pivote, integridad, corridas, marca de agua, tiempos y calidad):

```bash
docker exec -i docker_postgres psql -U psqluser -d bigdatatools1 < docs/consultas_evidencia.sql
```

En Windows PowerShell (el `<` no funciona ahí, así que primero se copia el archivo al contenedor):

```powershell
docker cp docs/consultas_evidencia.sql docker_postgres:/tmp/consultas.sql
docker exec -it docker_postgres psql -U psqluser -d bigdatatools1 -f /tmp/consultas.sql
```

Lista de capturas:
- [ ] `docker compose ps` con los 5 servicios arriba
- [ ] Prefect UI → *Runs*: corridas completa e incremental en estado *Completed*
- [ ] Prefect UI → grafo de tareas de una corrida y sus logs
- [ ] Prefect UI → *Artifacts*: `resumen-corrida`, `calidad-datos` y `metricas-modelos`
- [ ] Prefect UI → *Deployments*: `inspecciones-diarias` con la programación diaria
- [ ] Salida de `docs/consultas_evidencia.sql`
- [ ] MongoDB: `docker exec -it docker_mongo mongosh chicago --eval "db.inspecciones_raw.countDocuments()"`
- [ ] Dashboard: una captura por pestaña
- [ ] `pytest -v` en verde

## Problemas comunes

| Síntoma | Solución |
|---|---|
| `port is already allocated` (5433, 27017, 4200 u 8501) | Hay otro contenedor o programa usando ese puerto. Deténgalo (`docker ps`) o cambie el puerto en `docker-compose.yml` |
| `ModuleNotFoundError` solo dentro de Docker | Revise mayúsculas y extensiones de los archivos (`extraccion.py`, `__init__.py`). Windows no distingue mayúsculas, pero Linux sí |
| `ConnectionResetError: [WinError 10054]` al terminar el flujo en Windows | Es un aviso de Windows al cerrar la conexión con el servidor de Prefect. Sale después de `Completed` y no afecta nada |
| La API responde `429` o es muy lenta | Saque un *app token* gratis en data.cityofchicago.org y póngalo en `SODA_APP_TOKEN` del `.env` |
| Los mapas salen en blanco | Los mapas base necesitan internet |
| El dashboard dice "Aún no hay datos" | Corra el paso 4 y recargue la página |
| El contenedor `pipeline` se reinicia | Revise `docker compose logs pipeline` |