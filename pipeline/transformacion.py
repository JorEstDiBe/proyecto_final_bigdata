"""
TRANSFORMACIÓN (capa plata).

Toma los documentos crudos de MongoDB y produce tres tablas estructuradas:

1. inspecciones     -> una fila por inspección, limpia y tipada
2. violaciones      -> una fila por violación (formato LARGO / tidy, Sesiones 2 y 4)
3. establecimientos -> una fila por licencia (dimensión)

Además ubica cada inspección en su área comunitaria con GeoPandas (Sesión 4).
"""
import re
import shutil

import geopandas as gpd
import numpy as np
import pandas as pd

from pipeline import config

# Patrón de cada violación: "<número>. <DESCRIPCIÓN> - Comments: <comentario>"
PATRON_VIOLACION = r"^\s*(?P<numero>\d+)\.\s*(?P<descripcion>.*?)(?:\s*-\s*Comments:\s*(?P<comentario>.*))?\s*$"

# Normalización de Facility Type: (palabra clave, categoría). El orden importa.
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
    """Agrupa las muchas formas de escribir Facility Type en ~15 categorías."""
    texto = serie.fillna("").str.upper().str.replace("-", " ").str.strip()
    condiciones = [texto.str.contains(clave, regex=False) for clave, _ in GRUPOS_ESTABLECIMIENTO]
    categorias = [categoria for _, categoria in GRUPOS_ESTABLECIMIENTO]
    resultado = np.select(condiciones, categorias, default="OTRO")
    return pd.Series(np.where(texto == "", "DESCONOCIDO", resultado), index=serie.index)


def agrupar_tipo_inspeccion(serie: pd.Series) -> pd.Series:
    """Agrupa Inspection Type por motivo de la visita."""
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
    """Limpieza, tipado y variables derivadas de la tabla de inspecciones."""
    df = df.copy()

    # Tipos: ids numéricos y fechas
    df["inspection_id"] = pd.to_numeric(df["inspection_id"], errors="coerce").astype("Int64")
    df["fecha_inspeccion"] = pd.to_datetime(df["inspection_date"], errors="coerce").dt.normalize()
    df = df.dropna(subset=["inspection_id", "fecha_inspeccion"])

    # Duplicados: el portal advierte que pueden existir; se conserva una fila por inspección
    df = df.drop_duplicates(subset="inspection_id", keep="last")

    # Licencia: 0 o vacía no identifica al establecimiento
    df["license_id"] = pd.to_numeric(df["license_"], errors="coerce").astype("Int64")
    df.loc[df["license_id"] == 0, "license_id"] = pd.NA

    # Categóricas normalizadas
    df["tipo_establecimiento"] = normalizar_tipo_establecimiento(df["facility_type"])
    df["riesgo"] = pd.to_numeric(df["risk"].str.extract(r"Risk (\d)")[0], errors="coerce").astype("Int64")
    df["tipo_inspeccion"] = agrupar_tipo_inspeccion(df["inspection_type"])
    df["reinspeccion"] = df["inspection_type"].fillna("").str.upper().str.contains(r"RE[\s-]?INSP")
    df["resultado"] = df["results"].fillna("Sin dato").str.strip()

    # Variable objetivo: 1 = Fail, 0 = Pass / Pass w/ Conditions, nulo = no evaluable
    df["fallo"] = np.where(df["resultado"] == "Fail", 1, np.where(df["resultado"].isin(config.RESULTADOS_EVALUABLES), 0, np.nan))
    df["fallo"] = df["fallo"].astype("Int64")

    # Variables temporales y periodo normativo (antes / después del cambio de código)
    df["anio"] = df["fecha_inspeccion"].dt.year
    df["mes"] = df["fecha_inspeccion"].dt.month
    df["periodo"] = np.where(df["fecha_inspeccion"] < pd.Timestamp(config.FECHA_CAMBIO_CODIGO),
                             "Antes de jul-2018", "Desde jul-2018")

    # Coordenadas y código postal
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
    """
    Convierte el campo de texto 'violations' en una tabla larga:
    una fila por (inspección, violación) con número, descripción, comentario y gravedad.
    """
    viol = inspecciones[["inspection_id", "periodo", "violations"]].dropna(subset=["violations"])
    viol = viol.assign(texto=viol["violations"].str.split(r"\s+\|\s+", regex=True)).explode("texto")

    partes = viol["texto"].str.extract(PATRON_VIOLACION, flags=re.DOTALL)
    viol = pd.concat([viol[["inspection_id", "periodo"]], partes], axis=1)
    viol = viol.dropna(subset=["numero"])  # texto que no sigue el patrón
    viol["numero"] = viol["numero"].astype(int)
    viol["descripcion"] = viol["descripcion"].str.strip().str.upper()
    viol["comentario"] = viol["comentario"].str.strip()

    # Gravedad: antes de 2018 por rango de número; desde 2018 solo si el comentario trae la etiqueta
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
    """Spatial join (punto dentro de polígono) para asignar el área comunitaria."""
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
    """Dimensión de establecimientos: los datos de la inspección más reciente de cada licencia."""
    columnas = ["license_id", "nombre", "nombre_comercial", "tipo_establecimiento", "riesgo",
                "direccion", "zip", "latitud", "longitud", "area_comunitaria"]
    con_licencia = inspecciones.dropna(subset=["license_id"]).sort_values("fecha_inspeccion")
    return con_licencia.groupby("license_id", as_index=False).last()[columnas]


def transformar(crudo: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Ejecuta toda la transformación y devuelve (inspecciones, violaciones, establecimientos)."""
    inspecciones = limpiar_inspecciones(crudo)
    violaciones = parsear_violaciones(inspecciones)

    conteo = violaciones.groupby("inspection_id").size().rename("n_violaciones")
    inspecciones = inspecciones.merge(conteo, on="inspection_id", how="left")
    inspecciones["n_violaciones"] = inspecciones["n_violaciones"].fillna(0).astype(int)
    inspecciones = agregar_area_comunitaria(inspecciones).drop(columns=["violations"])

    establecimientos = construir_establecimientos(inspecciones)
    print(f"✓ Plata: {len(inspecciones)} inspecciones, {len(violaciones)} violaciones, "
          f"{len(establecimientos)} establecimientos")
    return inspecciones, violaciones, establecimientos


def validar_calidad(crudo: pd.DataFrame, inspecciones: pd.DataFrame, violaciones: pd.DataFrame) -> list[dict]:
    """
    Chequeos de calidad de datos (veracidad). Devuelve una lista de resultados
    que se guarda en control.calidad. Los críticos se revisan con revisar_criticos().
    """
    total_textos = crudo["violations"].dropna().str.split(r"\s+\|\s+", regex=True).str.len().sum()
    pct_sin_coord = inspecciones["latitud"].isna().mean() * 100
    pct_no_parseadas = (1 - len(violaciones) / total_textos) * 100 if total_textos else 0
    hoy = pd.Timestamp.today().normalize()
    fuera_rango = int(((inspecciones["fecha_inspeccion"] < "2010-01-01") | (inspecciones["fecha_inspeccion"] > hoy)).sum())

    chequeos = [
        {"chequeo": "Inspecciones en plata > 0", "valor": len(inspecciones), "critico": True,
         "ok": len(inspecciones) > 0},
        {"chequeo": "inspection_id duplicados", "valor": int(inspecciones["inspection_id"].duplicated().sum()),
         "critico": True, "ok": not inspecciones["inspection_id"].duplicated().any()},
        {"chequeo": "Fechas fuera de rango (antes de 2010 o futuras)", "valor": fuera_rango,
         "critico": False, "ok": fuera_rango == 0},
        {"chequeo": "Registros crudos descartados en limpieza (%)",
         "valor": round((1 - len(inspecciones) / len(crudo)) * 100, 2), "critico": False, "ok": True},
        {"chequeo": "Inspecciones sin coordenadas (%)", "valor": round(pct_sin_coord, 2), "critico": False,
         "ok": pct_sin_coord < 10},
        {"chequeo": "Violaciones que no siguen el patrón (%)", "valor": round(pct_no_parseadas, 2),
         "critico": False, "ok": pct_no_parseadas < 2},
        {"chequeo": "Inspecciones sin licencia válida (%)",
         "valor": round(inspecciones["license_id"].isna().mean() * 100, 2), "critico": False, "ok": True},
    ]

    # Tipos simples de Python para poder guardarlos en PostgreSQL y en los artefactos de Prefect
    return [{**c, "valor": float(c["valor"]), "ok": bool(c["ok"])} for c in chequeos]


def revisar_criticos(chequeos: list[dict]) -> None:
    """Detiene el pipeline (excepción) si falló algún chequeo crítico."""
    fallidos = [c["chequeo"] for c in chequeos if c["critico"] and not c["ok"]]
    if fallidos:
        raise ValueError(f"Chequeos críticos de calidad fallidos: {fallidos}")


def guardar_plata(inspecciones: pd.DataFrame, violaciones: pd.DataFrame, establecimientos: pd.DataFrame) -> None:
    """Guarda la capa plata en Parquet. Inspecciones particionadas por año (lectura selectiva)."""
    carpeta_insp = config.SILVER_DIR / "inspecciones"
    if carpeta_insp.exists():
        shutil.rmtree(carpeta_insp)  # la plata se recalcula completa desde bronce en cada corrida
    inspecciones.to_parquet(carpeta_insp, partition_cols=["anio"], index=False, engine="pyarrow")
    violaciones.to_parquet(config.SILVER_DIR / "violaciones.parquet", index=False, engine="pyarrow")
    establecimientos.to_parquet(config.SILVER_DIR / "establecimientos.parquet", index=False, engine="pyarrow")
    print(f"✓ Capa plata guardada en {config.SILVER_DIR}")