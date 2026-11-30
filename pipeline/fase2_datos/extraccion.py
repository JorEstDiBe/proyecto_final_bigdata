# Fase 2 de CRISP DM. Comprensión de los datos.
# Descarga las inspecciones de la API del portal de Chicago y las guarda sin cambios como NDJSON.
# Estos archivos son la capa bronce y permiten reintentar la carga sin volver a llamar a la API.
import json
from datetime import datetime
from pathlib import Path

import requests

from pipeline import config


def leer_pagina(params: dict) -> list[dict]:
    # Pide una página a la API y devuelve una lista de registros.
    headers = {"X-App-Token": config.SODA_APP_TOKEN} if config.SODA_APP_TOKEN else {}
    respuesta = requests.get(config.SODA_URL, params=params, headers=headers, timeout=120)
    respuesta.raise_for_status()  # Lanza un error si la API responde con un código de falla.
    return respuesta.json()


def extraer_inspecciones(desde: str | None = None) -> list[Path]:
    # Descarga las inspecciones por páginas usando limit y offset.
    # Sin fecha descarga todo el histórico y con fecha solo lo nuevo desde ese día.
    # Se vuelve a pedir el último día por si la ciudad publicó tarde y el upsert evita duplicados.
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

        # Cada página queda en su propio archivo con un registro JSON por línea.
        archivo = carpeta / f"pagina_{offset:07d}.ndjson"
        with open(archivo, "w", encoding="utf-8") as f:
            for registro in registros:
                f.write(json.dumps(registro, ensure_ascii=False) + "\n")
        archivos.append(archivo)
        print(f"Página con offset {offset}: {len(registros)} registros -> {archivo.name}")

        offset += len(registros)
        if len(registros) < config.TAMANO_PAGINA:  # Es la última página.
            break

    print(f"Extracción terminada: {offset} registros en {len(archivos)} archivos")
    return archivos


def descargar_areas_comunitarias() -> Path | None:
    # Descarga una sola vez los polígonos de las 77 áreas comunitarias de Chicago.
    # Si no se pueden descargar el pipeline sigue sin el dato de área.
    if config.AREAS_GEOJSON.exists():
        return config.AREAS_GEOJSON

    for url in config.AREAS_URLS:
        try:
            respuesta = requests.get(url, timeout=120)
            respuesta.raise_for_status()
            datos = respuesta.json()
            if datos.get("features"):
                config.AREAS_GEOJSON.write_text(json.dumps(datos), encoding="utf-8")
                print(f"Áreas comunitarias descargadas: {len(datos['features'])} polígonos")
                return config.AREAS_GEOJSON
        except Exception as e:
            print(f"No se pudo descargar {url}: {e}")

    print("Sin polígonos de áreas comunitarias: el análisis espacial usará solo coordenadas")
    return None
