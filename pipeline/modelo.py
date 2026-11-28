"""
MODELO PREDICTIVO: probabilidad de que una inspección resulte en 'Fail'.

- Variables: las que construye DuckDB con funciones de ventana (solo historial previo).
- Partición TEMPORAL: se entrena con el pasado y se prueba con el futuro,
  igual que se usaría en la vida real (nunca se mezclan fechas).
- Se comparan tres modelos de scikit-learn contra la regla actual de la ciudad
  (priorizar por nivel de riesgo).
- Métrica de negocio: % de fallas que se encuentran inspeccionando solo el 20 %
  de los establecimientos con mayor probabilidad.
"""
import json

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (average_precision_score, precision_recall_curve, precision_score,
                             recall_score, roc_auc_score, roc_curve)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from pipeline import config

VARIABLES_NUMERICAS = ["riesgo", "inspecciones_previas", "fallas_previas", "tasa_falla_previa",
                       "fallo_anterior", "violaciones_anteriores", "dias_desde_ultima",
                       "dias_en_historico", "mes", "reinspeccion"]
VARIABLES_CATEGORICAS = ["tipo_establecimiento", "tipo_inspeccion", "area_comunitaria"]
VARIABLES = VARIABLES_NUMERICAS + VARIABLES_CATEGORICAS
OBJETIVO = "fallo"

CARPETA_MODELO = config.GOLD_DIR / "modelo"


def preparar_x(df: pd.DataFrame) -> pd.DataFrame:
    """Deja las variables con tipos simples (float y texto) para scikit-learn."""
    x = df[VARIABLES].copy()
    for col in VARIABLES_NUMERICAS:
        x[col] = pd.to_numeric(x[col], errors="coerce").astype(float)
    for col in VARIABLES_CATEGORICAS:
        x[col] = x[col].astype(object).where(x[col].notna(), "DESCONOCIDO")
    return x


def particion_temporal(features: pd.DataFrame):
    """Entrenamiento: jul-2018 a la fecha de corte. Prueba: desde la fecha de corte."""
    df = features[features["fecha_inspeccion"] >= pd.Timestamp(config.FECHA_CAMBIO_CODIGO)]
    corte = pd.Timestamp(config.FECHA_CORTE_MODELO)
    entrenamiento = df[df["fecha_inspeccion"] < corte]
    prueba = df[df["fecha_inspeccion"] >= corte]
    print(f"Entrenamiento: {len(entrenamiento)} filas | Prueba: {len(prueba)} filas | Corte: {corte.date()}")
    return entrenamiento, prueba


def crear_preprocesador() -> ColumnTransformer:
    """Imputación + escalado para números; imputación + one-hot para categorías."""
    numericas = Pipeline([("imputar", SimpleImputer(strategy="median", add_indicator=True)),
                          ("escalar", StandardScaler())])
    categoricas = Pipeline([("imputar", SimpleImputer(strategy="most_frequent")),
                            ("one_hot", OneHotEncoder(handle_unknown="ignore", min_frequency=30,
                                                      sparse_output=False))])
    return ColumnTransformer([("num", numericas, VARIABLES_NUMERICAS),
                              ("cat", categoricas, VARIABLES_CATEGORICAS)])


def crear_modelos() -> dict:
    """Los tres modelos a comparar, todos con el mismo preprocesamiento."""
    return {
        "Regresión logística": LogisticRegression(max_iter=1000, class_weight="balanced"),
        "Random Forest": RandomForestClassifier(n_estimators=200, min_samples_leaf=20, n_jobs=-1,
                                                class_weight="balanced_subsample", random_state=42),
        "Gradient Boosting": HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05,
                                                            class_weight="balanced", random_state=42),
    }


def captura_top(y_real: np.ndarray, probabilidad: np.ndarray, porcentaje: float = 0.20) -> float:
    """% del total de fallas que se encuentran inspeccionando el top 'porcentaje' de mayor riesgo."""
    n = max(1, int(len(y_real) * porcentaje))
    orden = np.argsort(-probabilidad, kind="stable")
    return float(y_real[orden[:n]].sum() / max(1, y_real.sum()))


def curva_captura(y_real: np.ndarray, probabilidad: np.ndarray, puntos: int = 100) -> pd.DataFrame:
    """Curva de captura: % inspeccionado vs % de fallas encontradas."""
    orden = np.argsort(-probabilidad, kind="stable")
    acumulado = np.cumsum(y_real[orden]) / max(1, y_real.sum())
    fracciones = np.linspace(0.01, 1, puntos)
    indices = (fracciones * len(y_real)).astype(int) - 1
    return pd.DataFrame({"pct_inspeccionado": fracciones * 100, "pct_fallas_encontradas": acumulado[indices] * 100})


def _reducir(df: pd.DataFrame, maximo: int = 300) -> pd.DataFrame:
    """Reduce el número de puntos de una curva para que el dashboard cargue rápido."""
    if len(df) <= maximo:
        return df
    return df.iloc[np.linspace(0, len(df) - 1, maximo).astype(int)]


def evaluar(nombre: str, y_real: np.ndarray, probabilidad: np.ndarray):
    """Calcula las métricas y las curvas de un modelo."""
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


def entrenar_y_evaluar() -> dict:
    """Entrena los modelos, los compara, guarda el mejor y genera el ranking de prioridad."""
    CARPETA_MODELO.mkdir(parents=True, exist_ok=True)
    features = pd.read_parquet(config.GOLD_DIR / "features_modelo.parquet")
    features["fecha_inspeccion"] = pd.to_datetime(features["fecha_inspeccion"])
    entrenamiento, prueba = particion_temporal(features)
    if entrenamiento.empty or prueba.empty or entrenamiento[OBJETIVO].nunique() < 2:
        raise ValueError("No hay suficientes datos a ambos lados de la fecha de corte para entrenar.")

    x_train, y_train = preparar_x(entrenamiento), entrenamiento[OBJETIVO].astype(int).to_numpy()
    x_test, y_test = preparar_x(prueba), prueba[OBJETIVO].astype(int).to_numpy()

    # 1) Línea base: la regla actual (riesgo 1 = alto se inspecciona primero)
    puntaje_regla = (4 - x_test["riesgo"].fillna(3)).to_numpy()
    metricas, curvas = evaluar("Regla actual (nivel de riesgo)", y_test, puntaje_regla)
    metricas.update(precision=None, recall=None)   # la regla no da probabilidades: no hay umbral 0.5
    todas_metricas, todas_curvas = [metricas], [curvas]

    # 2) Modelos de machine learning
    entrenados = {}
    for nombre, estimador in crear_modelos().items():
        modelo = Pipeline([("preprocesar", crear_preprocesador()), ("modelo", estimador)])
        modelo.fit(x_train, y_train)
        probabilidad = modelo.predict_proba(x_test)[:, 1]
        metricas, curvas = evaluar(nombre, y_test, probabilidad)
        print(f"✓ {nombre}: {metricas}")
        todas_metricas.append(metricas)
        todas_curvas.append(curvas)
        entrenados[nombre] = modelo

    tabla_metricas = pd.DataFrame(todas_metricas)
    tabla_metricas["tasa_falla_prueba"] = round(float(y_test.mean()), 4)
    tabla_metricas["filas_entrenamiento"] = len(x_train)
    tabla_metricas["filas_prueba"] = len(x_test)

    # 3) El mejor modelo se escoge por PR-AUC (clase positiva minoritaria)
    solo_ml = tabla_metricas[tabla_metricas["modelo"].isin(entrenados.keys())]
    mejor_nombre = solo_ml.sort_values("pr_auc", ascending=False).iloc[0]["modelo"]
    mejor = entrenados[mejor_nombre]
    tabla_metricas["mejor"] = tabla_metricas["modelo"] == mejor_nombre
    print(f"★ Mejor modelo: {mejor_nombre}")

    # 4) Importancia por permutación (sobre una muestra de prueba para que sea rápido)
    muestra = x_test.sample(min(5000, len(x_test)), random_state=42)
    importancia = permutation_importance(mejor, muestra, prueba.loc[muestra.index, OBJETIVO].astype(int),
                                         scoring="roc_auc", n_repeats=5, random_state=42, n_jobs=1)
    tabla_importancia = (pd.DataFrame({"variable": VARIABLES,
                                       "importancia": importancia.importances_mean,
                                       "desviacion": importancia.importances_std})
                         .sort_values("importancia", ascending=False))

    # 5) Guardar resultados en la capa oro
    tabla_metricas.to_parquet(CARPETA_MODELO / "metricas.parquet", index=False)
    pd.concat(todas_curvas, ignore_index=True).to_parquet(CARPETA_MODELO / "curvas.parquet", index=False)
    tabla_importancia.to_parquet(CARPETA_MODELO / "importancia.parquet", index=False)
    joblib.dump(mejor, CARPETA_MODELO / "mejor_modelo.joblib")
    with open(CARPETA_MODELO / "metricas.json", "w", encoding="utf-8") as f:
        json.dump({"mejor_modelo": mejor_nombre, "metricas": todas_metricas}, f, ensure_ascii=False, indent=2)

    ranking = generar_ranking(mejor)
    return {"mejor_modelo": mejor_nombre, "metricas": tabla_metricas, "ranking": len(ranking)}


def generar_ranking(modelo: Pipeline, anios_activo: int = 3) -> pd.DataFrame:
    """
    Aplica el mejor modelo a la PRÓXIMA inspección rutinaria de cada establecimiento
    activo y los ordena por probabilidad de falla (lista de prioridad).
    """
    estado = pd.read_parquet(config.GOLD_DIR / "estado_establecimientos.parquet")
    estado["ultima_inspeccion"] = pd.to_datetime(estado["ultima_inspeccion"])
    estado["primera_inspeccion"] = pd.to_datetime(estado["primera_inspeccion"])

    # Fecha de referencia: la última fecha disponible en los datos
    referencia = estado["ultima_inspeccion"].max()
    activos = estado[estado["ultima_inspeccion"] >= referencia - pd.DateOffset(years=anios_activo)].copy()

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
    print(f"✓ Oro: ranking_prioridad.parquet ({len(ranking)} establecimientos activos)")
    return ranking