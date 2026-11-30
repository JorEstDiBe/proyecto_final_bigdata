# Conexiones a las bases de datos que usan todas las fases.
import psycopg2
from pymongo import MongoClient

from pipeline import config


def conectar_postgres():
    # Abre una conexión con el PostgreSQL que corre en Docker.
    return psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT, database=config.PG_DB,
                            user=config.PG_USER, password=config.PG_PASS)


def conectar_mongo() -> MongoClient:
    # Conecta a MongoDB y confirma la conexión con un ping.
    cliente = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=10000)
    cliente.admin.command("ping")
    print("Conectado a MongoDB")
    return cliente
