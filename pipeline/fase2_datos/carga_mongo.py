# Fase 2 de CRISP DM. Comprensión de los datos.
# Guarda cada inspección en MongoDB como un documento JSON tal como llega de la API.
# Primero se carga el dato crudo y después se transforma, como en el enfoque ELT.
# El id de la inspección es el id del documento, así repetir la carga no crea duplicados.
import json
from pathlib import Path

import pandas as pd
from pymongo import ReplaceOne
from pymongo.errors import BulkWriteError

from pipeline import config
from pipeline.conexiones import conectar_mongo


def agregar_ubicacion(doc: dict) -> dict:
    # Agrega un punto GeoJSON solo si la latitud y la longitud son válidas.
    try:
        lat, lon = float(doc["latitude"]), float(doc["longitude"])
        if -90 <= lat <= 90 and -180 <= lon <= 180:
            doc["ubicacion"] = {"type": "Point", "coordinates": [lon, lat]}
    except (KeyError, TypeError, ValueError):
        pass  # Si no hay coordenadas el documento se guarda igual pero sin ubicación.
    return doc


def _upsert_lote(coleccion, docs: list[dict]) -> int:
    # Inserta o reemplaza un lote de documentos y devuelve cuántos se escribieron.
    operaciones = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs]
    try:
        resultado = coleccion.bulk_write(operaciones, ordered=False)
        # Se suman los documentos nuevos y los que ya existían y se reemplazaron.
        return resultado.upserted_count + resultado.matched_count
    except BulkWriteError as bwe:
        # Con ordered en False los documentos buenos se escriben aunque algunos fallen.
        print(f"{len(bwe.details.get('writeErrors', []))} documentos con error en el lote")
        return bwe.details.get("nUpserted", 0) + bwe.details.get("nMatched", 0)


def cargar_ndjson_a_mongo(archivos: list[Path], tamano_lote: int = 2000) -> int:
    # Carga los archivos NDJSON de la capa bronce a la colección inspecciones_raw.
    cliente = None
    total = 0
    try:
        cliente = conectar_mongo()
        coleccion = cliente[config.MONGO_DB][config.MONGO_COLECCION]

        for archivo in archivos:
            lote = []
            with open(archivo, encoding="utf-8") as f:
                for linea in f:
                    doc = json.loads(linea)
                    doc["_id"] = int(doc["inspection_id"])
                    lote.append(agregar_ubicacion(doc))
                    if len(lote) == tamano_lote:
                        total += _upsert_lote(coleccion, lote)
                        lote = []
            if lote:
                total += _upsert_lote(coleccion, lote)

        # Índices para buscar por licencia o nombre y para las consultas geoespaciales.
        coleccion.create_index("license_")
        coleccion.create_index("dba_name")
        coleccion.create_index([("ubicacion", "2dsphere")])
        print(f"{total} documentos escritos. Total en la colección: {coleccion.count_documents({})}")
        return total
    finally:
        if cliente:
            cliente.close()


def leer_inspecciones_mongo() -> pd.DataFrame:
    # Lee la colección cruda a un DataFrame que es la entrada de la capa plata.
    cliente = None
    try:
        cliente = conectar_mongo()
        coleccion = cliente[config.MONGO_DB][config.MONGO_COLECCION]
        # Solo se traen los campos que se usan y se dejan por fuera los calculados por el portal.
        campos = ["inspection_id", "dba_name", "aka_name", "license_", "facility_type", "risk",
                  "address", "city", "state", "zip", "inspection_date", "inspection_type",
                  "results", "violations", "latitude", "longitude"]
        cursor = coleccion.find({}, {c: 1 for c in campos} | {"_id": 0}).batch_size(5000)
        df = pd.DataFrame(list(cursor), columns=campos)
        print(f"{len(df)} documentos leídos de MongoDB")
        return df
    finally:
        if cliente:
            cliente.close()
