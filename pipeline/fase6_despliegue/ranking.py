# Fase 6 de CRISP DM. Despliegue.
# Usa el mejor modelo para ordenar los establecimientos activos por probabilidad de falla.
# Esta lista es la que se muestra en el dashboard para decidir a quién inspeccionar primero.
import numpy as np
import pandas as pd
from sklearn.pipeline import Pipeline

from pipeline import config
from pipeline.fase4_modelado.modelo import preparar_x


def generar_ranking(modelo: Pipeline, anios_activo: int = 3) -> pd.DataFrame:
    # Calcula la probabilidad de falla en la próxima inspección rutinaria de cada establecimiento activo.
    estado = pd.read_parquet(config.GOLD_DIR / "estado_establecimientos.parquet")
    estado["ultima_inspeccion"] = pd.to_datetime(estado["ultima_inspeccion"])
    estado["primera_inspeccion"] = pd.to_datetime(estado["primera_inspeccion"])

    # La fecha de referencia es la última fecha que hay en los datos.
    referencia = estado["ultima_inspeccion"].max()
    activos = estado[estado["ultima_inspeccion"] >= referencia - pd.DateOffset(years=anios_activo)].copy()

    # Se arman las variables como si la próxima visita fuera una inspección rutinaria hoy.
    activos["dias_desde_ultima"] = (referencia - activos["ultima_inspeccion"]).dt.days
    activos["dias_en_historico"] = (referencia - activos["primera_inspeccion"]).dt.days
    activos["mes"] = referencia.month
    activos["tipo_inspeccion"] = "RUTINARIA"
    activos["reinspeccion"] = 0

    activos["probabilidad_falla"] = modelo.predict_proba(preparar_x(activos))[:, 1].round(4)
    activos = activos.sort_values("probabilidad_falla", ascending=False).reset_index(drop=True)
    activos["prioridad"] = np.arange(1, len(activos) + 1)

    columnas = ["prioridad", "license_id", "nombre", "direccion", "tipo_establecimiento", "riesgo",
                "area_comunitaria", "probabilidad_falla", "inspecciones_previas", "fallas_previas",
                "fallo_anterior", "ultima_inspeccion", "latitud", "longitud"]
    ranking = activos[columnas]
    ranking.to_parquet(config.GOLD_DIR / "ranking_prioridad.parquet", index=False)
    print(f"Oro: ranking_prioridad.parquet ({len(ranking)} establecimientos activos)")
    return ranking
