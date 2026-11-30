# Tablas de control del pipeline en PostgreSQL.
# Guardan la marca de agua, el resumen de cada corrida, los tiempos y la calidad.
from datetime import date

from pipeline.conexiones import conectar_postgres


def leer_marca_agua() -> date | None:
    # Devuelve la última fecha de inspección cargada o None si nunca se ha cargado nada.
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
    # Guarda la nueva marca de agua y solo se llama cuando la corrida terminó bien.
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
    # Guarda el resumen de la corrida, el tiempo de cada tarea y los chequeos de calidad.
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
        print(f"Corrida {corrida['run_id']} registrada con estado {corrida['estado']}")
    except Exception as e:
        print("No se pudo registrar la corrida:", e)
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()
