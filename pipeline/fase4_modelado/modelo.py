# Fase 4 de CRISP DM. Modelado.
# Entrena tres modelos de clasificación que estiman la probabilidad de que una inspección falle.
# Las variables vienen de la capa oro y solo usan el historial anterior a cada inspección.
# La partición es temporal y se entrena con el pasado para probar con el futuro.
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from pipeline import config

VARIABLES_NUMERICAS = ["riesgo", "inspecciones_previas", "fallas_previas", "tasa_falla_previa",
                       "fallo_anterior", "violaciones_anteriores", "dias_desde_ultima",
                       "dias_en_historico", "mes", "reinspeccion"]
VARIABLES_CATEGORICAS = ["tipo_establecimiento", "tipo_inspeccion", "area_comunitaria"]
VARIABLES = VARIABLES_NUMERICAS + VARIABLES_CATEGORICAS
OBJETIVO = "fallo"

# Carpeta de la capa oro donde quedan el modelo y sus resultados.
CARPETA_MODELO = config.GOLD_DIR / "modelo"


def preparar_x(df: pd.DataFrame) -> pd.DataFrame:
    # Deja las variables como números o texto para que scikit learn las pueda usar.
    x = df[VARIABLES].copy()
    for col in VARIABLES_NUMERICAS:
        x[col] = pd.to_numeric(x[col], errors="coerce").astype(float)
    for col in VARIABLES_CATEGORICAS:
        x[col] = x[col].astype(object).where(x[col].notna(), "DESCONOCIDO")
    return x


def particion_temporal(features: pd.DataFrame):
    # Entrena desde julio de 2018 hasta la fecha de corte y prueba desde la fecha de corte.
    df = features[features["fecha_inspeccion"] >= pd.Timestamp(config.FECHA_CAMBIO_CODIGO)]
    corte = pd.Timestamp(config.FECHA_CORTE_MODELO)
    entrenamiento = df[df["fecha_inspeccion"] < corte]
    prueba = df[df["fecha_inspeccion"] >= corte]
    print(f"Entrenamiento: {len(entrenamiento)} filas | Prueba: {len(prueba)} filas | Corte: {corte.date()}")
    return entrenamiento, prueba


def crear_preprocesador() -> ColumnTransformer:
    # Los números se imputan con la mediana y se escalan.
    # Las categorías se imputan con la moda y se pasan a variables dummy.
    numericas = Pipeline([("imputar", SimpleImputer(strategy="median", add_indicator=True)),
                          ("escalar", StandardScaler())])
    categoricas = Pipeline([("imputar", SimpleImputer(strategy="most_frequent")),
                            ("one_hot", OneHotEncoder(handle_unknown="ignore", min_frequency=30,
                                                      sparse_output=False))])
    return ColumnTransformer([("num", numericas, VARIABLES_NUMERICAS),
                              ("cat", categoricas, VARIABLES_CATEGORICAS)])


def crear_modelos() -> dict:
    # Los tres modelos que se comparan, todos con el mismo preprocesamiento.
    return {
        "Regresión logística": LogisticRegression(max_iter=1000, class_weight="balanced"),
        "Random Forest": RandomForestClassifier(n_estimators=200, min_samples_leaf=20, n_jobs=-1,
                                                class_weight="balanced_subsample", random_state=42),
        "Gradient Boosting": HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05,
                                                            class_weight="balanced", random_state=42),
    }


def entrenar_modelos() -> dict:
    # Lee las variables, hace la partición temporal y entrena los tres modelos.
    CARPETA_MODELO.mkdir(parents=True, exist_ok=True)
    features = pd.read_parquet(config.GOLD_DIR / "features_modelo.parquet")
    features["fecha_inspeccion"] = pd.to_datetime(features["fecha_inspeccion"])
    entrenamiento, prueba = particion_temporal(features)
    if entrenamiento.empty or prueba.empty or entrenamiento[OBJETIVO].nunique() < 2:
        raise ValueError("No hay suficientes datos a ambos lados de la fecha de corte para entrenar.")

    x_train, y_train = preparar_x(entrenamiento), entrenamiento[OBJETIVO].astype(int).to_numpy()

    entrenados = {}
    for nombre, estimador in crear_modelos().items():
        modelo = Pipeline([("preprocesar", crear_preprocesador()), ("modelo", estimador)])
        modelo.fit(x_train, y_train)
        entrenados[nombre] = modelo
        print(f"Modelo entrenado: {nombre}")

    # El conjunto de prueba se pasa a la fase de evaluación sin haberlo usado en el entrenamiento.
    return {"modelos": entrenados, "prueba": prueba, "filas_entrenamiento": len(x_train)}
