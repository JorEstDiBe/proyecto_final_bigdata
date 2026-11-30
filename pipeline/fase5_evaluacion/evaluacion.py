# Fase 5 de CRISP DM. Evaluación.
# Compara los modelos contra la regla actual de la ciudad en el periodo de prueba.
# La métrica del negocio es el porcentaje de fallas que se encuentran revisando el 20 % de mayor riesgo.
# Como las fallas son la clase minoritaria el mejor modelo se escoge por PR AUC.
import json

import joblib
import numpy as np
import pandas as pd
from sklearn.inspection import permutation_importance
from sklearn.metrics import (average_precision_score, precision_recall_curve, precision_score,
                             recall_score, roc_auc_score, roc_curve)

from pipeline.fase1_negocio.negocio import PORCENTAJE_PRIORIDAD, puntaje_regla_actual
from pipeline.fase4_modelado.modelo import CARPETA_MODELO, OBJETIVO, VARIABLES, preparar_x


def captura_top(y_real: np.ndarray, probabilidad: np.ndarray, porcentaje: float = PORCENTAJE_PRIORIDAD) -> float:
    # Porcentaje del total de fallas que aparece en el grupo de mayor riesgo.
    n = max(1, int(len(y_real) * porcentaje))
    orden = np.argsort(-probabilidad, kind="stable")
    return float(y_real[orden[:n]].sum() / max(1, y_real.sum()))


def curva_captura(y_real: np.ndarray, probabilidad: np.ndarray, puntos: int = 100) -> pd.DataFrame:
    # Relaciona el porcentaje inspeccionado con el porcentaje de fallas encontradas.
    orden = np.argsort(-probabilidad, kind="stable")
    acumulado = np.cumsum(y_real[orden]) / max(1, y_real.sum())
    fracciones = np.linspace(0.01, 1, puntos)
    indices = (fracciones * len(y_real)).astype(int) - 1
    return pd.DataFrame({"pct_inspeccionado": fracciones * 100, "pct_fallas_encontradas": acumulado[indices] * 100})


def _reducir(df: pd.DataFrame, maximo: int = 300) -> pd.DataFrame:
    # Deja menos puntos en una curva para que el dashboard cargue rápido.
    if len(df) <= maximo:
        return df
    return df.iloc[np.linspace(0, len(df) - 1, maximo).astype(int)]


def evaluar(nombre: str, y_real: np.ndarray, probabilidad: np.ndarray):
    # Calcula las métricas y las curvas de un modelo.
    prediccion = (probabilidad >= 0.5).astype(int)
    metricas = {
        "modelo": nombre,
        "roc_auc": round(roc_auc_score(y_real, probabilidad), 4),
        "pr_auc": round(average_precision_score(y_real, probabilidad), 4),
        "precision": round(precision_score(y_real, prediccion, zero_division=0), 4),
        "recall": round(recall_score(y_real, prediccion, zero_division=0), 4),
        "captura_top20": round(captura_top(y_real, probabilidad), 4),
    }
    fpr, tpr, _ = roc_curve(y_real, probabilidad)
    precision, recall, _ = precision_recall_curve(y_real, probabilidad)
    curvas = [
        _reducir(pd.DataFrame({"curva": "ROC", "x": fpr, "y": tpr})),
        _reducir(pd.DataFrame({"curva": "Precisión-Recall", "x": recall, "y": precision})),
        curva_captura(y_real, probabilidad).rename(columns={"pct_inspeccionado": "x",
                                                            "pct_fallas_encontradas": "y"})
                                           .assign(curva="Captura"),
    ]
    curvas = pd.concat(curvas, ignore_index=True).assign(modelo=nombre)
    return metricas, curvas


def evaluar_modelos(resultado_modelado: dict) -> dict:
    # Evalúa la regla actual y los tres modelos, escoge el mejor y guarda los resultados.
    entrenados = resultado_modelado["modelos"]
    prueba = resultado_modelado["prueba"]
    x_test, y_test = preparar_x(prueba), prueba[OBJETIVO].astype(int).to_numpy()

    # La línea base es la regla actual que prioriza por nivel de riesgo.
    metricas, curvas = evaluar("Regla actual (nivel de riesgo)", y_test, puntaje_regla_actual(x_test["riesgo"]))
    metricas.update(precision=None, recall=None)  # La regla no da probabilidades y no tiene umbral.
    todas_metricas, todas_curvas = [metricas], [curvas]

    for nombre, modelo in entrenados.items():
        probabilidad = modelo.predict_proba(x_test)[:, 1]
        metricas, curvas = evaluar(nombre, y_test, probabilidad)
        print(f"{nombre}: {metricas}")
        todas_metricas.append(metricas)
        todas_curvas.append(curvas)

    tabla_metricas = pd.DataFrame(todas_metricas)
    tabla_metricas["tasa_falla_prueba"] = round(float(y_test.mean()), 4)
    tabla_metricas["filas_entrenamiento"] = resultado_modelado["filas_entrenamiento"]
    tabla_metricas["filas_prueba"] = len(x_test)

    # El mejor modelo se escoge por PR AUC entre los modelos de machine learning.
    solo_ml = tabla_metricas[tabla_metricas["modelo"].isin(entrenados.keys())]
    mejor_nombre = solo_ml.sort_values("pr_auc", ascending=False).iloc[0]["modelo"]
    mejor = entrenados[mejor_nombre]
    tabla_metricas["mejor"] = tabla_metricas["modelo"] == mejor_nombre
    print(f"★ Mejor modelo: {mejor_nombre}")

    # La importancia por permutación se calcula sobre una muestra para que sea rápida.
    muestra = x_test.sample(min(5000, len(x_test)), random_state=42)
    importancia = permutation_importance(mejor, muestra, prueba.loc[muestra.index, OBJETIVO].astype(int),
                                         scoring="roc_auc", n_repeats=5, random_state=42, n_jobs=1)
    tabla_importancia = (pd.DataFrame({"variable": VARIABLES,
                                       "importancia": importancia.importances_mean,
                                       "desviacion": importancia.importances_std})
                         .sort_values("importancia", ascending=False))

    # Los resultados quedan en la capa oro para el dashboard y las evidencias.
    CARPETA_MODELO.mkdir(parents=True, exist_ok=True)
    tabla_metricas.to_parquet(CARPETA_MODELO / "metricas.parquet", index=False)
    pd.concat(todas_curvas, ignore_index=True).to_parquet(CARPETA_MODELO / "curvas.parquet", index=False)
    tabla_importancia.to_parquet(CARPETA_MODELO / "importancia.parquet", index=False)
    joblib.dump(mejor, CARPETA_MODELO / "mejor_modelo.joblib")
    with open(CARPETA_MODELO / "metricas.json", "w", encoding="utf-8") as f:
        json.dump({"mejor_modelo": mejor_nombre, "metricas": todas_metricas}, f, ensure_ascii=False, indent=2)

    return {"mejor_modelo": mejor_nombre, "modelo": mejor, "metricas": tabla_metricas}
