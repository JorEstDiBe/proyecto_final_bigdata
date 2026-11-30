# Fase 3 de CRISP DM. Preparación de los datos.
# Carga la capa plata en PostgreSQL con su modelo relacional.
# Se usa COPY porque es mucho más rápido que insertar fila por fila.
import io

import pandas as pd

from pipeline import config
from pipeline.conexiones import conectar_postgres


def crear_esquema() -> None:
    # Ejecuta el archivo sql/01_esquema.sql que crea las tablas si no existen.
    ddl = (config.BASE_DIR / "sql" / "01_esquema.sql").read_text(encoding="utf-8")
    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
        print("Esquemas silver y control listos en PostgreSQL")
    except Exception as e:
        print("Error creando el esquema:", e)
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()


def _copiar_dataframe(cur, df: pd.DataFrame, tabla: str) -> None:
    # Pasa un DataFrame a una tabla con COPY usando un CSV en memoria.
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)
    columnas = ", ".join(df.columns)
    cur.copy_expert(f"COPY {tabla} ({columnas}) FROM STDIN WITH (FORMAT CSV, NULL '')", buffer)


def cargar_plata(inspecciones: pd.DataFrame, violaciones: pd.DataFrame, establecimientos: pd.DataFrame) -> None:
    # Recarga toda la capa plata en una sola transacción.
    # Si algo falla se hace rollback y las tablas quedan como estaban.
    insp = inspecciones.copy()
    insp["fecha_inspeccion"] = insp["fecha_inspeccion"].dt.strftime("%Y-%m-%d")
    viol = violaciones[["inspection_id", "periodo", "numero", "descripcion", "comentario", "gravedad"]]

    conn = None
    try:
        conn = conectar_postgres()
        with conn.cursor() as cur:
            cur.execute("TRUNCATE silver.violaciones, silver.inspecciones, silver.establecimientos;")
            # Se carga primero la tabla de establecimientos por las llaves foráneas.
            _copiar_dataframe(cur, establecimientos, "silver.establecimientos")
            _copiar_dataframe(cur, insp, "silver.inspecciones")
            _copiar_dataframe(cur, viol, "silver.violaciones")
        conn.commit()
        print(f"PostgreSQL: {len(establecimientos)} establecimientos, {len(insp)} inspecciones, "
              f"{len(viol)} violaciones")
    except Exception as e:
        print("Error cargando PostgreSQL:", e)
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()
