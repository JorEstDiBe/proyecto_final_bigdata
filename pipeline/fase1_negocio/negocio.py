# Fase 1 de CRISP DM. Comprensión del negocio.
# Aquí se define la pregunta del proyecto, la variable objetivo y la regla actual de la ciudad.
import numpy as np
import pandas as pd

from pipeline import config

PREGUNTA = ("¿Qué establecimientos de Chicago tienen más probabilidad de fallar su próxima "
            "inspección sanitaria y qué factores lo explican?")

# La inspección que se quiere predecir es la que termina en Fail.
RESULTADO_FALLA = "Fail"

# Porcentaje de establecimientos que la ciudad alcanzaría a revisar primero.
PORCENTAJE_PRIORIDAD = 0.20


def definir_objetivo(resultado: pd.Series) -> pd.Series:
    # Convierte el resultado en la variable objetivo.
    # Vale 1 si falló, 0 si pasó y queda vacía si la inspección no se pudo evaluar.
    fallo = np.where(resultado == RESULTADO_FALLA, 1,
                     np.where(resultado.isin(config.RESULTADOS_EVALUABLES), 0, np.nan))
    return pd.Series(fallo, index=resultado.index).astype("Int64")


def puntaje_regla_actual(riesgo: pd.Series) -> np.ndarray:
    # Reproduce la regla actual de la ciudad que inspecciona primero el riesgo 1.
    # Un riesgo más alto recibe un puntaje mayor y los vacíos se tratan como riesgo bajo.
    return (4 - riesgo.fillna(3)).to_numpy()
