# Fase 3 de CRISP DM. Preparación de los datos.
# Toma los documentos crudos de MongoDB y arma tres tablas limpias para la capa plata.
# La tabla de inspecciones tiene una fila por inspección.
# La tabla de violaciones tiene una fila por violación en formato largo.
# La tabla de establecimientos tiene una fila por licencia.
# También ubica cada inspección en su área comunitaria con GeoPandas.
import re
import shutil

import geopandas as gpd
import numpy as np
import pandas as pd

from pipeline import config
from pipeline.fase1_negocio.negocio import definir_objetivo

# Patrón de cada violación con su número, su descripción y su comentario.
PATRON_VIOLACION = r"^\s*(?P<numero>\d+)\.\s*(?P<descripcion>.*?)(?:\s*-\s*Comments:\s*(?P<comentario>.*))?\s*$"

# Palabras clave para agrupar el tipo de establecimiento. El orden importa.
GRUPOS_ESTABLECIMIENTO = [
    ("RESTAURANT", "RESTAURANTE"),
    ("GROCERY", "TIENDA DE ALIMENTOS"),
    ("DAYCARE", "GUARDERIA"),
    ("DAY CARE", "GUARDERIA"),
    ("CHILDREN", "GUARDERIA"),
    ("SCHOOL", "COLEGIO"),
    ("BAKERY", "PANADERIA"),
    ("LONG TERM CARE", "HOGAR GERIATRICO"),
    ("NURSING", "HOGAR GERIATRICO"),
    ("HOSPITAL", "HOSPITAL"),
    ("CATERING", "CATERING"),
    ("LIQUOR", "LICORERA"),
    ("MOBILE", "VENTA MOVIL"),
    ("GAS STATION", "ESTACION DE GASOLINA"),
    ("COFFEE", "CAFETERIA"),
    ("CAFE", "CAFETERIA"),
    ("WHOLESALE", "MAYORISTA"),
    ("BANQUET", "BANQUETES"),
]


def normalizar_tipo_establecimiento(serie: pd.Series) -> pd.Series:
    # Agrupa las muchas formas de escribir el tipo de establecimiento en unas 15 categorías.
    texto = serie.fillna("").str.upper().str.replace("-", " ").str.strip()
    condiciones = [texto.str.contains(clave, regex=False) for clave, _ in GRUPOS_ESTABLECIMIENTO]
    categorias = [categoria for _, categoria in GRUPOS_ESTABLECIMIENTO]
    resultado = np.select(condiciones, categorias, default="OTRO")
    return pd.Series(np.where(texto == "", "DESCONOCIDO", resultado), index=serie.index)


def agrupar_tipo_inspeccion(serie: pd.Series) -> pd.Series:
    # Agrupa el tipo de inspección según el motivo de la visita.
    texto = serie.fillna("").str.upper()
    condiciones = [
        texto.str.contains("CANVAS"),
        texto.str.contains("POISON"),
        texto.str.contains("COMPLAIN"),
        texto.str.contains("LICEN"),
    ]
    categorias = ["RUTINARIA", "SOSPECHA DE INTOXICACION", "QUEJA", "LICENCIA"]
    return pd.Series(np.select(condiciones, categorias, default="OTRA"), index=serie.index)


def limpiar_inspecciones(df: pd.DataFrame) -> pd.DataFrame:
    # Limpia, convierte los tipos y crea las variables derivadas de cada inspección.
    df = df.copy()

    # Los ids pasan a número y la fecha a tipo fecha.
    df["inspection_id"] = pd.to_numeric(df["inspection_id"], errors="coerce").astype("Int64")
    df["fecha_inspeccion"] = pd.to_datetime(df["inspection_date"], errors="coerce").dt.normalize()
    df = df.dropna(subset=["inspection_id", "fecha_inspeccion"])

    # El portal avisa que puede haber duplicados y se deja una fila por inspección.
    df = df.drop_duplicates(subset="inspection_id", keep="last")

    # Una licencia vacía o igual a 0 no identifica al establecimiento.
    df["license_id"] = pd.to_numeric(df["license_"], errors="coerce").astype("Int64")
    df.loc[df["license_id"] == 0, "license_id"] = pd.NA

    # Variables categóricas normalizadas.
    df["tipo_establecimiento"] = normalizar_tipo_establecimiento(df["facility_type"])
    df["riesgo"] = pd.to_numeric(df["risk"].str.extract(r"Risk (\d)")[0], errors="coerce").astype("Int64")
    df["tipo_inspeccion"] = agrupar_tipo_inspeccion(df["inspection_type"])
    df["reinspeccion"] = df["inspection_type"].fillna("").str.upper().str.contains(r"RE[\s-]?INSP")
    df["resultado"] = df["results"].fillna("Sin dato").str.strip()

    # La variable objetivo se define en la fase de comprensión del negocio.
    df["fallo"] = definir_objetivo(df["resultado"])

    # Año, mes y periodo antes o después del cambio de código de 2018.
    df["anio"] = df["fecha_inspeccion"].dt.year
    df["mes"] = df["fecha_inspeccion"].dt.month
    df["periodo"] = np.where(df["fecha_inspeccion"] < pd.Timestamp(config.FECHA_CAMBIO_CODIGO),
                             "Antes de jul-2018", "Desde jul-2018")

    # Coordenadas numéricas y código postal de cinco dígitos.
    df["latitud"] = pd.to_numeric(df["latitude"], errors="coerce")
    df["longitud"] = pd.to_numeric(df["longitude"], errors="coerce")
    df["zip"] = df["zip"].astype("str").str.extract(r"(\d{5})")[0]

    df = df.rename(columns={"dba_name": "nombre", "aka_name": "nombre_comercial",
                            "address": "direccion", "inspection_type": "tipo_inspeccion_original",
                            "facility_type": "tipo_establecimiento_original"})
    columnas = ["inspection_id", "license_id", "nombre", "nombre_comercial", "tipo_establecimiento",
                "tipo_establecimiento_original", "riesgo", "direccion", "zip", "latitud", "longitud",
                "fecha_inspeccion", "anio", "mes", "periodo", "tipo_inspeccion", "tipo_inspeccion_original",
                "reinspeccion", "resultado", "fallo", "violations"]
    return df[columnas].sort_values("fecha_inspeccion").reset_index(drop=True)


def parsear_violaciones(inspecciones: pd.DataFrame) -> pd.DataFrame:
    # Separa el texto de violaciones en una tabla larga con una fila por violación.
    viol = inspecciones[["inspection_id", "periodo", "violations"]].dropna(subset=["violations"])
    viol = viol.assign(texto=viol["violations"].str.split(r"\s+\|\s+", regex=True)).explode("texto")

    partes = viol["texto"].str.extract(PATRON_VIOLACION, flags=re.DOTALL)
    viol = pd.concat([viol[["inspection_id", "periodo"]], partes], axis=1)
    viol = viol.dropna(subset=["numero"])  # Se descarta el texto que no sigue el patrón.
    viol["numero"] = viol["numero"].astype(int)
    viol["descripcion"] = viol["descripcion"].str.strip().str.upper()
    viol["comentario"] = viol["comentario"].str.strip()

    # Antes de 2018 la gravedad sale del número de la violación.
    # Desde 2018 sale de la etiqueta que trae el comentario.
    comentario = viol["comentario"].fillna("").str.upper()
    antes = viol["periodo"] == "Antes de jul-2018"
    viol["gravedad"] = np.select(
        [antes & (viol["numero"] <= 14), antes & (viol["numero"] <= 29), antes & (viol["numero"] <= 44),
         antes,
         comentario.str.contains("PRIORITY FOUNDATION"), comentario.str.contains("PRIORITY"),
         comentario.str.contains(r"\bCORE\b")],
        ["CRITICA", "GRAVE", "MENOR", "OTRA",
         "PRIORITARIA BASE", "PRIORITARIA", "BASICA"],
        default="SIN CLASIFICAR",
    )
    return viol.reset_index(drop=True)


def agregar_area_comunitaria(inspecciones: pd.DataFrame) -> pd.DataFrame:
    # Asigna el área comunitaria con un cruce espacial de punto dentro de polígono.
    df = inspecciones.copy()
    if not config.AREAS_GEOJSON.exists():
        df["area_comunitaria"] = "SIN AREA"
        return df

    areas = gpd.read_file(config.AREAS_GEOJSON).to_crs("EPSG:4326")
    col_nombre = next(c for c in areas.columns if c.lower() == "community")
    areas = areas[[col_nombre, "geometry"]].rename(columns={col_nombre: "area_comunitaria"})

    con_coordenadas = df.dropna(subset=["latitud", "longitud"])
    puntos = gpd.GeoDataFrame(
        con_coordenadas[["inspection_id"]],
        geometry=gpd.points_from_xy(con_coordenadas["longitud"], con_coordenadas["latitud"]),
        crs="EPSG:4326",
    )
    unidos = gpd.sjoin(puntos, areas, how="left", predicate="within").drop_duplicates("inspection_id")

    df = df.merge(unidos[["inspection_id", "area_comunitaria"]], on="inspection_id", how="left")
    df["area_comunitaria"] = df["area_comunitaria"].fillna("SIN AREA").str.upper()
    return df


def construir_establecimientos(inspecciones: pd.DataFrame) -> pd.DataFrame:
    # Arma la tabla de establecimientos con los datos de la inspección más reciente de cada licencia.
    columnas = ["license_id", "nombre", "nombre_comercial", "tipo_establecimiento", "riesgo",
                "direccion", "zip", "latitud", "longitud", "area_comunitaria"]
    con_licencia = inspecciones.dropna(subset=["license_id"]).sort_values("fecha_inspeccion")
    return con_licencia.groupby("license_id", as_index=False).last()[columnas]


def transformar(crudo: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    # Corre toda la transformación y devuelve inspecciones, violaciones y establecimientos.
    inspecciones = limpiar_inspecciones(crudo)
    violaciones = parsear_violaciones(inspecciones)

    # Cada inspección guarda cuántas violaciones tuvo.
    conteo = violaciones.groupby("inspection_id").size().rename("n_violaciones")
    inspecciones = inspecciones.merge(conteo, on="inspection_id", how="left")
    inspecciones["n_violaciones"] = inspecciones["n_violaciones"].fillna(0).astype(int)
    inspecciones = agregar_area_comunitaria(inspecciones).drop(columns=["violations"])

    establecimientos = construir_establecimientos(inspecciones)
    print(f"Plata: {len(inspecciones)} inspecciones, {len(violaciones)} violaciones, "
          f"{len(establecimientos)} establecimientos")
    return inspecciones, violaciones, establecimientos


def guardar_plata(inspecciones: pd.DataFrame, violaciones: pd.DataFrame, establecimientos: pd.DataFrame) -> None:
    # Guarda la capa plata en Parquet.
    # Las inspecciones se parten por año para que las consultas lean solo los años que necesitan.
    carpeta_insp = config.SILVER_DIR / "inspecciones"
    if carpeta_insp.exists():
        shutil.rmtree(carpeta_insp)  # La plata se recalcula completa desde bronce en cada corrida.
    inspecciones.to_parquet(carpeta_insp, partition_cols=["anio"], index=False, engine="pyarrow")
    violaciones.to_parquet(config.SILVER_DIR / "violaciones.parquet", index=False, engine="pyarrow")
    establecimientos.to_parquet(config.SILVER_DIR / "establecimientos.parquet", index=False, engine="pyarrow")
