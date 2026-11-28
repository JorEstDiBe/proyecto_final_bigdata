"""
EXTRACCIÓN (capa bronce).

Descarga las inspecciones desde la API SODA del portal de datos abiertos de
Chicago y las guarda SIN MODIFICAR como NDJSON (un JSON por línea), igual que
en el ETL de datos semiestructurados del Taller 4 (USGS -> NDJSON -> MongoDB).

Los archivos NDJSON son el "staging": si falla la carga a MongoDB, se puede
reintentar desde el archivo sin volver a llamar a la API (lógica de reinicio).
"""
import json
from datetime import datetime
from pathlib import Path

import requests

from pipeline import config


def leer_pagina(params: dict) -> list[dict]:
    """Hace una petición GET a la API SODA y devuelve una lista de registros (dict)."""
    headers = {"X-App-Token": config.SODA_APP_TOKEN} if config.SODA_APP_TOKEN else {}
    respuesta = requests.get(config.SODA_URL, params=params, headers=headers, timeout=120)
    respuesta.raise_for_status()  # lanza excepción si la API responde con error (4xx, 5xx)
    return respuesta.json()


def extraer_inspecciones(desde: str | None = None) -> list[Path]:
    """
    Descarga las inspecciones por páginas ($limit / $offset).

    - desde = None  -> carga completa (todo el histórico desde 2010).
    - desde = fecha -> carga incremental: solo inspecciones con fecha >= 'desde'.
      Se usa >= (y no >) para volver a traer el último día, por si la ciudad
      publicó inspecciones tarde; los duplicados se resuelven con upsert en MongoDB.
    """
    carpeta = config.BRONZE_DIR / f"extraccion_{datetime.now():%Y%m%d_%H%M%S}"
    carpeta.mkdir(parents=True, exist_ok=True)

    archivos = []
    offset = 0
    while True:
        params = {"$limit": config.TAMANO_PAGINA, "$offset": offset, "$order": "inspection_id"}
        if desde:
            params["$where"] = f"inspection_date >= '{desde}T00:00:00'"

        registros = leer_pagina(params)
        if not registros:
            break

        archivo = carpeta / f"pagina_{offset:07d}.ndjson"
        with open(archivo, "w", encoding="utf-8") as f:
            for registro in registros:
                f.write(json.dumps(registro, ensure_ascii=False) + "\n")
        archivos.append(archivo)
        print(f"✓ Página con offset {offset}: {len(registros)} registros -> {archivo.name}")

        offset += len(registros)
        if len(registros) < config.TAMANO_PAGINA:  # última página
            break

    print(f"✓ Extracción terminada: {offset} registros en {len(archivos)} archivos")
    return archivos


def descargar_areas_comunitarias() -> Path | None:
    """
    Descarga una sola vez los polígonos de las 77 áreas comunitarias de Chicago
    (GeoJSON). Si no se puede descargar, el pipeline sigue sin el dato de área.
    """
    if config.AREAS_GEOJSON.exists():
        return config.AREAS_GEOJSON

    for url in config.AREAS_URLS:
        try:
            respuesta = requests.get(url, timeout=120)
            respuesta.raise_for_status()
            datos = respuesta.json()
            if datos.get("features"):
                config.AREAS_GEOJSON.write_text(json.dumps(datos), encoding="utf-8")
                print(f"✓ Áreas comunitarias descargadas: {len(datos['features'])} polígonos")
                return config.AREAS_GEOJSON
        except Exception as e:
            print(f"✗ No se pudo descargar {url}: {e}")

    print("✗ Sin polígonos de áreas comunitarias: el análisis espacial usará solo coordenadas")
    return None