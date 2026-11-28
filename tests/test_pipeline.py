"""
Pruebas unitarias de las reglas más importantes del pipeline.
Correr:  pytest -q
"""
import duckdb
import numpy as np
import pandas as pd

from pipeline.analitica import SQL_FEATURES
from pipeline.modelo import captura_top
from pipeline.transformacion import (limpiar_inspecciones, normalizar_tipo_establecimiento,
                                     parsear_violaciones, validar_calidad)


def registro(inspection_id, fecha, resultado="Pass", licencia="100", violaciones=None, **extra):
    """Un registro con el formato de la API de Chicago."""
    base = {"inspection_id": str(inspection_id), "dba_name": "LOCAL", "aka_name": "LOCAL",
            "license_": licencia, "facility_type": "Restaurant", "risk": "Risk 1 (High)",
            "address": "123 W MADISON ST", "zip": "60602", "inspection_date": f"{fecha}T00:00:00.000",
            "inspection_type": "Canvass", "results": resultado, "violations": violaciones,
            "latitude": "41.88", "longitude": "-87.63"}
    return {**base, **extra}


def test_parseo_violaciones_y_gravedad():
    crudo = pd.DataFrame([
        registro(1, "2016-05-10", violaciones="3. POTENTIALLY HAZARDOUS FOOD - Comments: TOO WARM | "
                                              "33. FOOD AND NON-FOOD CONTACT EQUIPMENT - Comments: DIRTY"),
        registro(2, "2020-02-01", violaciones="55. PHYSICAL FACILITIES - Comments: PRIORITY FOUNDATION VIOLATION 7-38"
                                              " | 47. FOOD CONTACT SURFACES - Comments: CORE VIOLATION"),
    ])
    viol = parsear_violaciones(limpiar_inspecciones(crudo))
    assert len(viol) == 4
    assert viol["numero"].tolist() == [3, 33, 55, 47]
    assert viol["gravedad"].tolist() == ["CRITICA", "MENOR", "PRIORITARIA BASE", "BASICA"]
    assert viol.iloc[0]["comentario"] == "TOO WARM"


def test_limpieza_objetivo_licencia_y_duplicados():
    crudo = pd.DataFrame([
        registro(1, "2020-01-01", "Fail"),
        registro(2, "2020-01-02", "Pass w/ Conditions", licencia="0"),
        registro(3, "2020-01-03", "Out of Business"),
        registro(3, "2020-01-03", "Out of Business"),   # duplicado
    ])
    insp = limpiar_inspecciones(crudo)
    assert len(insp) == 3
    assert insp["fallo"].tolist()[:2] == [1, 0]
    assert pd.isna(insp["fallo"].iloc[2])                # no evaluable
    assert pd.isna(insp["license_id"].iloc[1])           # licencia 0 = sin licencia
    assert insp["periodo"].iloc[0] == "Desde jul-2018"


def test_normalizacion_tipo_establecimiento():
    tipos = pd.Series(["Restaurant", "Daycare (2 - 6 Years)", "GROCERY STORE", "Long-Term Care", None, "Kiosk"])
    assert normalizar_tipo_establecimiento(tipos).tolist() == [
        "RESTAURANTE", "GUARDERIA", "TIENDA DE ALIMENTOS", "HOGAR GERIATRICO", "DESCONOCIDO", "OTRO"]


def test_variables_del_modelo_sin_fuga_de_informacion():
    """Las variables de una inspección solo pueden usar inspecciones ANTERIORES del mismo local."""
    inspecciones = pd.DataFrame({
        "inspection_id": [1, 2, 3], "license_id": [100, 100, 100],
        "fecha_inspeccion": pd.to_datetime(["2020-01-01", "2020-06-01", "2021-01-01"]),
        "fallo": [1, 0, 1], "n_violaciones": [5, 1, 4], "tipo_establecimiento": "RESTAURANTE", "riesgo": 1,
        "tipo_inspeccion": "RUTINARIA", "reinspeccion": False, "area_comunitaria": "LOOP", "mes": [1, 6, 1],
    })
    con = duckdb.connect()
    con.register("inspecciones", inspecciones)
    f = con.execute(SQL_FEATURES + " ORDER BY fecha_inspeccion").df()

    assert f["inspecciones_previas"].tolist() == [0, 1, 2]
    assert f["fallas_previas"].tolist() == [0, 1, 1]          # nunca incluye el resultado actual
    assert pd.isna(f["fallo_anterior"].iloc[0]) and f["fallo_anterior"].tolist()[1:] == [1, 0]
    assert pd.isna(f["violaciones_anteriores"].iloc[0]) and f["violaciones_anteriores"].tolist()[1:] == [5, 1]
    assert f["dias_desde_ultima"].tolist()[1:] == [152, 214]


def test_captura_top20():
    y = np.array([1, 1, 0, 0, 0, 0, 0, 0, 0, 1])
    perfecto = np.array([0.9, 0.8, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.7])
    assert captura_top(y, perfecto, 0.20) == 2 / 3


def test_chequeos_de_calidad():
    crudo = pd.DataFrame([registro(1, "2020-01-01", violaciones="1. X - Comments: Y | TEXTO RARO"),
                          registro(2, "2020-01-02")])
    insp = limpiar_inspecciones(crudo)
    calidad = {c["chequeo"]: c for c in validar_calidad(crudo, insp, parsear_violaciones(insp))}
    assert calidad["inspection_id duplicados"]["ok"] is True
    assert calidad["Violaciones que no siguen el patrón (%)"]["valor"] == 50.0