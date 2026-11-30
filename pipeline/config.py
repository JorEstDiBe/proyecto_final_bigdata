# Configuración central del proyecto.
# Las credenciales se leen del archivo .env y nunca se escriben en el código.
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# Rutas de las capas del lakehouse.
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))
BRONZE_DIR = DATA_DIR / "bronze"        # Datos crudos tal como llegan de la API.
SILVER_DIR = DATA_DIR / "silver"        # Datos limpios y estructurados.
GOLD_DIR = DATA_DIR / "gold"            # Tablas analíticas y resultados del modelo.
REFERENCE_DIR = DATA_DIR / "reference"  # Polígonos de las áreas comunitarias.
AREAS_GEOJSON = REFERENCE_DIR / "areas_comunitarias.geojson"

# Carpeta donde cada corrida deja sus evidencias.
EVIDENCIAS_DIR = Path(os.getenv("EVIDENCIAS_DIR", BASE_DIR / "evidencias"))

# Fuente de datos del portal de datos abiertos de Chicago.
SODA_URL = os.getenv("SODA_URL", "https://data.cityofchicago.org/resource/4ijn-s7e5.json")
AREAS_URLS = [
    "https://data.cityofchicago.org/resource/igwz-8jzy.geojson?$limit=200",
    "https://data.cityofchicago.org/api/geospatial/igwz-8jzy?method=export&format=GeoJSON",
]
SODA_APP_TOKEN = os.getenv("SODA_APP_TOKEN", "")  # Es opcional y evita los límites de la API.
TAMANO_PAGINA = int(os.getenv("TAMANO_PAGINA", "50000"))

# Conexión a PostgreSQL.
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = os.getenv("PG_PORT", "5433")
PG_DB = os.getenv("PG_DB", "bigdatatools1")
PG_USER = os.getenv("PG_USER", "psqluser")
PG_PASS = os.getenv("PG_PASS", "psqlpass")

# Conexión a MongoDB.
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "chicago")
MONGO_COLECCION = "inspecciones_raw"

# Reglas del negocio que usan varias fases.
FECHA_CAMBIO_CODIGO = "2018-07-01"   # Fecha del nuevo código de alimentos de Chicago.
FECHA_CORTE_MODELO = os.getenv("FECHA_CORTE_MODELO", "2025-01-01")  # Separa entrenamiento y prueba.
RESULTADOS_EVALUABLES = ["Pass", "Pass w/ Conditions", "Fail"]

# Dirección de la interfaz de Prefect que se enlaza desde el dashboard.
PREFECT_UI_URL = os.getenv("PREFECT_UI_URL", "http://localhost:4200")


def crear_carpetas() -> None:
    # Crea las carpetas de las capas si no existen.
    for carpeta in [BRONZE_DIR, SILVER_DIR, GOLD_DIR, REFERENCE_DIR, EVIDENCIAS_DIR]:
        carpeta.mkdir(parents=True, exist_ok=True)
