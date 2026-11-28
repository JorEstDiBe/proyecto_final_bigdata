"""
CARGA A POSTGRESQL (capa plata, dato estructurado) y tablas de CONTROL.

Igual que en bigdata1_postgres_conn.py del Taller 2: conexión con psycopg2,
credenciales desde .env y carga masiva con COPY (mucho más rápido que INSERT
fila por fila).
"""
import io
from datetime import date

import pandas as pd
import psycopg2

from pipeline import config


def conectar_postgres():
    """Abre una conexión con el PostgreSQL dockerizado."""
    return psycopg2.connect(host=config.PG_HOST, port=config.PG_PORT, database=config.PG_DB,
                            user=config.PG_USER, password=config.PG_PASS)


def crear_esquema() -> None:
    """Ejecuta el DDL de sql/01_esquema.sql (idempotente: CREATE ... IF NOT EXISTS)."""
    ddl = (config.BASE_DIR / "sql" / "01_esquema.sql").read_text(encoding="utf-8")
    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
        print("✓ Esquemas silver y control listos en PostgreSQL")
    except Exception as e:
        print("✗ Error creando el esquema:", e)
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()


def _copiar_dataframe(cur, df: pd.DataFrame, tabla: str) -> None:
    """Carga un DataFrame a una tabla con COPY ... FROM STDIN (formato CSV en memoria)."""
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)
    columnas = ", ".join(df.columns)
    cur.copy_expert(f"COPY {tabla} ({columnas}) FROM STDIN WITH (FORMAT CSV, NULL '')", buffer)


def cargar_plata(inspecciones: pd.DataFrame, violaciones: pd.DataFrame, establecimientos: pd.DataFrame) -> None:
    """
    Recarga completa de la capa plata en una sola transacción (ACID):
    si algo falla, se hace rollback y las tablas quedan como estaban.
    """
    insp = inspecciones.copy()
    insp["fecha_inspeccion"] = insp["fecha_inspeccion"].dt.strftime("%Y-%m-%d")
    viol = violaciones[["inspection_id", "periodo", "numero", "descripcion", "comentario", "gravedad"]]

    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            cur.execute("TRUNCATE silver.violaciones, silver.inspecciones, silver.establecimientos;")
            _copiar_dataframe(cur, establecimientos, "silver.establecimientos")
            _copiar_dataframe(cur, insp, "silver.inspecciones")
            _copiar_dataframe(cur, viol, "silver.violaciones")
        conn.commit()
        print(f"✓ PostgreSQL: {len(establecimientos)} establecimientos, {len(insp)} inspecciones, "
              f"{len(viol)} violaciones")
    except Exception as e:
        print("✗ Error cargando PostgreSQL:", e)
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()


# ---------------------------------------------------------------------
# Control del pipeline: marca de agua, corridas, tiempos y calidad
# ---------------------------------------------------------------------

def leer_marca_agua() -> date | None:
    """Última fecha de inspección cargada. None = nunca se ha cargado nada."""
    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            cur.execute("SELECT ultima_fecha FROM control.marca_agua WHERE id = 1;")
            fila = cur.fetchone()
        return fila[0] if fila else None
    finally:
        if conn:
            conn.close()


def actualizar_marca_agua(ultima_fecha: date) -> None:
    """Guarda la nueva marca de agua (solo se llama si la corrida terminó bien)."""
    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO control.marca_agua (id, ultima_fecha, actualizado) VALUES (1, %s, NOW())
                ON CONFLICT (id) DO UPDATE SET ultima_fecha = EXCLUDED.ultima_fecha, actualizado = NOW();
            """, (ultima_fecha,))
        conn.commit()
    finally:
        if conn:
            conn.close()


def registrar_corrida(corrida: dict, tiempos: list[dict], calidad: list[dict]) -> None:
    """Guarda el resumen de la corrida, el tiempo de cada tarea y los chequeos de calidad."""
    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            columnas = ", ".join(corrida.keys())
            marcadores = ", ".join(["%s"] * len(corrida))
            cur.execute(f"INSERT INTO control.pipeline_runs ({columnas}) VALUES ({marcadores}) "
                        f"ON CONFLICT (run_id) DO NOTHING;", list(corrida.values()))
            for t in tiempos:
                cur.execute("INSERT INTO control.tiempos_tareas VALUES (%s, %s, %s);",
                            (corrida["run_id"], t["tarea"], t["segundos"]))
            for c in calidad:
                cur.execute("INSERT INTO control.calidad VALUES (%s, %s, %s, %s, %s);",
                            (corrida["run_id"], c["chequeo"], c["valor"], c["critico"], c["ok"]))
        conn.commit()
        print(f"✓ Corrida {corrida['run_id']} registrada con estado {corrida['estado']}")
    except Exception as e:
        print("✗ No se pudo registrar la corrida:", e)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()