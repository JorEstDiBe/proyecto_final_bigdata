# Fase 2 de CRISP DM. Comprensión de los datos.
# Revisa la calidad de los datos en cada corrida.
# Los resultados se guardan en la tabla control.calidad y los críticos detienen el pipeline.
import pandas as pd


def validar_calidad(crudo: pd.DataFrame, inspecciones: pd.DataFrame, violaciones: pd.DataFrame) -> list[dict]:
    # Calcula los chequeos de calidad y devuelve una lista con el resultado de cada uno.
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

    # Se pasan a tipos simples de Python para poder guardarlos en PostgreSQL y en Prefect.
    return [{**c, "valor": float(c["valor"]), "ok": bool(c["ok"])} for c in chequeos]


def revisar_criticos(chequeos: list[dict]) -> None:
    # Detiene el pipeline si falló algún chequeo crítico.
    fallidos = [c["chequeo"] for c in chequeos if c["critico"] and not c["ok"]]
    if fallidos:
        raise ValueError(f"Chequeos críticos de calidad fallidos: {fallidos}")
