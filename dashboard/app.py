"""
DASHBOARD DE STREAMLIT — Inspecciones de alimentos de Chicago.

Lee las tres representaciones de los datos:
- Capa oro (Parquet)        -> indicadores, mapa y modelo
- PostgreSQL (control)      -> observabilidad del pipeline
- MongoDB (bronce, JSON)    -> documento crudo de un establecimiento

Correr:  streamlit run dashboard/app.py
"""
import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient
from sqlalchemy import create_engine

sys.path.append(str(Path(__file__).resolve().parent.parent))
from pipeline import config  # noqa: E402

st.set_page_config(page_title="Inspecciones de alimentos — Chicago", page_icon="🍽️", layout="wide")

# --- Colores (mismo orden siempre; la identidad nunca depende solo del color: hay leyenda) ---
AZUL, NARANJA, AQUA, GRIS = "#257de0", "#f47230", "#00b894", "#9c9c9c"
COLORES_PERIODO = {"Antes de jul-2018": AZUL, "Desde jul-2018": NARANJA}
COLORES_MODELO = {"Regla actual (nivel de riesgo)": GRIS, "Regresión logística": AZUL,
                  "Random Forest": NARANJA, "Gradient Boosting": AQUA}
SECUENCIAL = ["#cce3fd", "#84b9f3", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
CENTRO_CHICAGO = {"lat": 41.84, "lon": -87.68}


def estilo(fig, alto: int = 380):
    """Estilo común: fondo limpio, rejilla suave y leyenda arriba."""
    fig.update_layout(template="plotly_white", height=alto, margin=dict(l=10, r=10, t=85, b=10),
                      title=dict(y=0.98, yanchor="top", x=0.01),
                      legend=dict(orientation="h", yanchor="bottom", y=1.01, x=0, title_text=""),
                      hoverlabel=dict(bgcolor="white"))
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#eeeeee")
    return fig


# ---------------------------------------------------------------------
# Acceso a datos (con caché para no releer en cada interacción)
# ---------------------------------------------------------------------

@st.cache_data(ttl=600)
def leer_oro(nombre: str) -> pd.DataFrame | None:
    ruta = config.GOLD_DIR / f"{nombre}.parquet"
    return pd.read_parquet(ruta) if ruta.exists() else None


@st.cache_data(ttl=600)
def consultar_plata(sql: str, parametros: list | None = None) -> pd.DataFrame:
    """Consulta los Parquet de la capa plata con DuckDB (sin cargarlos completos a memoria)."""
    plata = config.SILVER_DIR.as_posix()
    con = duckdb.connect()
    con.execute(f"CREATE VIEW inspecciones AS SELECT * FROM "
                f"read_parquet('{plata}/inspecciones/**/*.parquet', hive_partitioning = true)")
    con.execute(f"CREATE VIEW establecimientos AS SELECT * FROM read_parquet('{plata}/establecimientos.parquet')")
    df = con.execute(sql, parametros or []).df()
    con.close()
    return df


@st.cache_resource
def motor_postgres():
    url = f"postgresql+psycopg2://{config.PG_USER}:{config.PG_PASS}@{config.PG_HOST}:{config.PG_PORT}/{config.PG_DB}"
    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=60)
def consultar_postgres(sql: str) -> pd.DataFrame | None:
    try:
        return pd.read_sql(sql, motor_postgres())
    except Exception:
        return None


def documento_mongo(inspection_id: int) -> dict | None:
    """Documento crudo (tal como llegó de la API) guardado en la capa bronce."""
    try:
        cliente = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=3000)
        doc = cliente[config.MONGO_DB][config.MONGO_COLECCION].find_one({"_id": int(inspection_id)})
        cliente.close()
        return doc
    except Exception:
        return None


@st.cache_data
def geojson_areas() -> dict | None:
    if not config.AREAS_GEOJSON.exists():
        return None
    datos = json.loads(config.AREAS_GEOJSON.read_text(encoding="utf-8"))
    for f in datos["features"]:   # los nombres en plata están en mayúsculas
        props = {k.lower(): v for k, v in f["properties"].items()}
        f["properties"]["area"] = str(props.get("community", "")).upper()
    return datos


# ---------------------------------------------------------------------
# Encabezado
# ---------------------------------------------------------------------

st.title("🍽️ Inspecciones de alimentos de Chicago")
st.caption("Pipeline: API SODA → MongoDB (bronce) → Parquet + PostgreSQL (plata) → DuckDB (oro) → modelo · "
           "orquestado con Prefect")

mensual = leer_oro("tasa_falla_mensual")
if mensual is None:
    st.info("Aún no hay datos. Corra primero el pipeline:  `python -m pipeline.flujo`")
    st.stop()

periodo_sel = st.radio("Periodo del código de alimentos", ["Desde jul-2018", "Antes de jul-2018"],
                       horizontal=True,
                       help="En julio de 2018 Chicago cambió el código de alimentos y la forma de clasificar "
                            "las violaciones, por eso los análisis se separan por periodo.")

tabs = st.tabs(["📊 Resumen", "🔎 Factores de riesgo", "🗺️ Mapa", "🤖 Modelo y prioridad",
                "🏪 Establecimiento", "🩺 Observabilidad"])

# ---------------------------------------------------------------------
# 1. Resumen
# ---------------------------------------------------------------------
with tabs[0]:
    resultados = leer_oro("resultados")
    ranking = leer_oro("ranking_prioridad")
    del_periodo = mensual[mensual["periodo"] == periodo_sel]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Inspecciones totales", f"{int(resultados['inspecciones'].sum()):,}")
    c2.metric(f"Tasa de falla ({periodo_sel.lower()})",
              f"{100 * del_periodo['fallas'].sum() / max(1, del_periodo['evaluadas'].sum()):.1f} %")
    c3.metric("Establecimientos activos", f"{len(ranking):,}" if ranking is not None else "—")
    c4.metric("Último mes con datos", mensual["mes"].max().strftime("%b %Y"))

    fig = px.line(mensual, x="mes", y="tasa_falla", color="periodo", color_discrete_map=COLORES_PERIODO,
                  labels={"mes": "", "tasa_falla": "Tasa de falla (%)", "periodo": ""},
                  title="Tasa de falla mensual (inspecciones Pass / Pass w/ Conditions / Fail)",
                  hover_data={"evaluadas": ":,", "fallas": ":,.0f"})
    fig.update_traces(line_width=2)
    corte = pd.Timestamp(config.FECHA_CAMBIO_CODIGO)
    fig.add_shape(type="line", x0=corte, x1=corte, y0=0, y1=1, yref="paper", line=dict(color=GRIS, dash="dot"))
    fig.add_annotation(x=corte, y=1, yref="paper", text="Nuevo código (jul-2018)", showarrow=False,
                       yanchor="bottom", font=dict(color="#666666"))
    st.plotly_chart(estilo(fig), width="stretch")

    res = resultados[resultados["periodo"] == periodo_sel].sort_values("inspecciones")
    fig = px.bar(res, x="inspecciones", y="resultado", orientation="h", color_discrete_sequence=[AZUL],
                 title=f"Resultados de las inspecciones ({periodo_sel.lower()})",
                 labels={"inspecciones": "Inspecciones", "resultado": ""})
    st.plotly_chart(estilo(fig, 320), width="stretch")

# ---------------------------------------------------------------------
# 2. Factores de riesgo
# ---------------------------------------------------------------------
with tabs[1]:
    categorias = leer_oro("tasa_falla_categoria")
    dimension = st.selectbox("Comparar la tasa de falla por", categorias["dimension"].unique())
    datos = categorias[categorias["dimension"] == dimension].sort_values("tasa_falla")
    fig = px.bar(datos, x="tasa_falla", y="categoria", color="periodo", barmode="group", orientation="h",
                 color_discrete_map=COLORES_PERIODO, hover_data={"evaluadas": ":,"},
                 labels={"tasa_falla": "Tasa de falla (%)", "categoria": ""},
                 title=f"Tasa de falla por {dimension.lower()}")
    st.plotly_chart(estilo(fig, 120 + 28 * datos["categoria"].nunique()), width="stretch")

    st.subheader("Violaciones más frecuentes")
    top = leer_oro("top_violaciones")
    top = top[top["periodo"] == periodo_sel].nlargest(10, "veces").sort_values("veces")
    top["etiqueta"] = top["numero"].astype(str) + ". " + top["descripcion"].str.slice(0, 60)
    fig = px.bar(top, x="veces", y="etiqueta", orientation="h", color_discrete_sequence=[AZUL],
                 hover_data={"gravedad": True, "pct_inspecciones_fallidas": ":.1f", "etiqueta": False},
                 labels={"veces": "Veces registrada", "etiqueta": "",
                         "pct_inspecciones_fallidas": "% en inspecciones fallidas"},
                 title=f"Top 10 violaciones ({periodo_sel.lower()})")
    st.plotly_chart(estilo(fig, 420), width="stretch")
    st.dataframe(top.sort_values("veces", ascending=False)[
        ["numero", "descripcion", "gravedad", "veces", "pct_inspecciones_fallidas"]],
        hide_index=True, width="stretch")

# ---------------------------------------------------------------------
# 3. Mapa
# ---------------------------------------------------------------------
with tabs[2]:
    areas = leer_oro("tasa_falla_area")
    geo = geojson_areas()
    if geo is not None and areas is not None and not areas.empty:
        datos = areas[(areas["periodo"] == periodo_sel) & (areas["evaluadas"] >= 30)]
        fig = px.choropleth_map(datos, geojson=geo, locations="area_comunitaria", featureidkey="properties.area",
                                color="tasa_falla", color_continuous_scale=SECUENCIAL, center=CENTRO_CHICAGO,
                                zoom=9.2, opacity=0.75, map_style="carto-positron",
                                hover_data={"evaluadas": ":,", "fallas": ":,.0f"},
                                labels={"tasa_falla": "Tasa de falla (%)", "area_comunitaria": "Área"},
                                title=f"Tasa de falla por área comunitaria ({periodo_sel.lower()})")
        st.plotly_chart(estilo(fig, 620), width="stretch")
        st.caption("Solo áreas con al menos 30 inspecciones evaluadas.")
    else:
        st.warning("No hay polígonos de áreas comunitarias; se muestra solo el mapa de establecimientos.")

    ranking = leer_oro("ranking_prioridad")
    if ranking is not None:
        n = st.slider("Establecimientos de mayor prioridad a mostrar", 50, 1000, 200, step=50)
        puntos = ranking.head(n).dropna(subset=["latitud", "longitud"])
        fig = px.scatter_map(puntos, lat="latitud", lon="longitud", color="probabilidad_falla",
                             color_continuous_scale=SECUENCIAL[1:], center=CENTRO_CHICAGO, zoom=9.2,
                             map_style="carto-positron", hover_name="nombre",
                             hover_data={"prioridad": True, "tipo_establecimiento": True, "latitud": False,
                                         "longitud": False, "probabilidad_falla": ":.2f"},
                             labels={"probabilidad_falla": "Prob. de falla"},
                             title=f"Top {n} establecimientos para la próxima ronda de inspección")
        fig.update_traces(marker_size=9)
        st.plotly_chart(estilo(fig, 560), width="stretch")

# ---------------------------------------------------------------------
# 4. Modelo y prioridad
# ---------------------------------------------------------------------
with tabs[3]:
    metricas = leer_oro("modelo/metricas")
    if metricas is None:
        st.info("El modelo aún no se ha entrenado.")
    else:
        mejor = metricas[metricas["mejor"]].iloc[0]
        regla = metricas[metricas["modelo"].str.startswith("Regla")].iloc[0]
        c1, c2, c3 = st.columns(3)
        c1.metric("Mejor modelo", mejor["modelo"])
        c2.metric("Fallas encontradas revisando el 20 % de mayor riesgo", f"{100 * mejor['captura_top20']:.1f} %",
                  delta=f"{100 * (mejor['captura_top20'] - regla['captura_top20']):+.1f} pts vs. regla actual")
        c3.metric("ROC-AUC / PR-AUC", f"{mejor['roc_auc']:.3f} / {mejor['pr_auc']:.3f}")
        st.caption(f"Entrenamiento: {int(mejor['filas_entrenamiento']):,} inspecciones (jul-2018 a "
                   f"{config.FECHA_CORTE_MODELO}) · Prueba: {int(mejor['filas_prueba']):,} inspecciones posteriores · "
                   f"Tasa de falla en prueba: {100 * mejor['tasa_falla_prueba']:.1f} %")

        tabla = metricas[["modelo", "roc_auc", "pr_auc", "precision", "recall", "captura_top20"]].copy()
        st.dataframe(tabla, hide_index=True, width="stretch",
                     column_config={"modelo": "Modelo", "roc_auc": "ROC-AUC", "pr_auc": "PR-AUC",
                                    "precision": "Precisión", "recall": "Recall (sensibilidad)",
                                    "captura_top20": st.column_config.NumberColumn("Captura top 20 %",
                                                                                   format="percent")})
        st.caption("La regla actual no da una probabilidad, por eso no tiene precisión ni recall con umbral 0.5. "
                   "La métrica de negocio es la captura: qué % de las fallas se encuentran revisando solo el 20 % "
                   "de los establecimientos con mayor puntaje.")

        curvas = leer_oro("modelo/curvas")
        captura = curvas[curvas["curva"] == "Captura"]
        fig = px.line(captura, x="x", y="y", color="modelo", color_discrete_map=COLORES_MODELO,
                      labels={"x": "% de establecimientos inspeccionados", "y": "% de fallas encontradas"},
                      title="Curva de captura: ¿cuántas fallas encuentro si inspecciono primero a los de mayor riesgo?")
        fig.add_trace(go.Scatter(x=[0, 100], y=[0, 100], mode="lines", name="Al azar",
                                 line=dict(color="#cccccc", dash="dash", width=1)))
        fig.add_shape(type="line", x0=20, x1=20, y0=0, y1=100, line=dict(color=GRIS, dash="dot"))
        fig.update_traces(line_width=2, selector=dict(type="scatter"))
        st.plotly_chart(estilo(fig, 440), width="stretch")

        col1, col2 = st.columns(2)
        roc = curvas[curvas["curva"] == "ROC"]
        fig = px.line(roc, x="x", y="y", color="modelo", color_discrete_map=COLORES_MODELO, title="Curva ROC",
                      labels={"x": "Tasa de falsos positivos", "y": "Tasa de verdaderos positivos"})
        col1.plotly_chart(estilo(fig, 380), width="stretch")
        importancia = leer_oro("modelo/importancia").sort_values("importancia")
        fig = px.bar(importancia, x="importancia", y="variable", orientation="h", color_discrete_sequence=[AZUL],
                     error_x="desviacion", title=f"Importancia de variables ({mejor['modelo']})",
                     labels={"importancia": "Caída del ROC-AUC al permutar", "variable": ""})
        col2.plotly_chart(estilo(fig, 380), width="stretch")

        st.subheader("Lista de prioridad para la próxima inspección rutinaria")
        ranking = leer_oro("ranking_prioridad")
        f1, f2 = st.columns(2)
        tipo = f1.multiselect("Tipo de establecimiento", sorted(ranking["tipo_establecimiento"].dropna().unique()))
        area = f2.multiselect("Área comunitaria", sorted(ranking["area_comunitaria"].dropna().unique()))
        filtrado = ranking
        if tipo:
            filtrado = filtrado[filtrado["tipo_establecimiento"].isin(tipo)]
        if area:
            filtrado = filtrado[filtrado["area_comunitaria"].isin(area)]
        st.dataframe(filtrado.drop(columns=["latitud", "longitud"]).head(100), hide_index=True,
                     width="stretch",
                     column_config={"probabilidad_falla": st.column_config.ProgressColumn(
                         "Probabilidad de falla", min_value=0, max_value=1, format="%.2f")})
        st.download_button("Descargar lista completa (CSV)", filtrado.to_csv(index=False).encode("utf-8"),
                           "lista_prioridad.csv", "text/csv")

# ---------------------------------------------------------------------
# 5. Ficha de un establecimiento (plata + documento crudo de MongoDB)
# ---------------------------------------------------------------------
with tabs[4]:
    busqueda = st.text_input("Buscar por nombre o número de licencia", placeholder="Ej.: SUBWAY o 1234567")
    if busqueda:
        if busqueda.strip().isdigit():
            encontrados = consultar_plata("SELECT * FROM establecimientos WHERE license_id = ?",
                                          [int(busqueda.strip())])
        else:
            encontrados = consultar_plata("SELECT * FROM establecimientos WHERE nombre ILIKE ? "
                                          "OR nombre_comercial ILIKE ? LIMIT 50",
                                          [f"%{busqueda.strip()}%", f"%{busqueda.strip()}%"])
        if encontrados.empty:
            st.warning("No se encontró ningún establecimiento.")
        else:
            opciones = {f"{r.nombre} — {r.direccion} (licencia {r.license_id})": r.license_id
                        for r in encontrados.itertuples()}
            licencia = opciones[st.selectbox("Establecimiento", list(opciones))]
            historial = consultar_plata(
                "SELECT inspection_id, fecha_inspeccion, tipo_inspeccion, resultado, n_violaciones "
                "FROM inspecciones WHERE license_id = ? ORDER BY fecha_inspeccion DESC", [int(licencia)])
            fila = encontrados[encontrados["license_id"] == licencia].iloc[0]
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Tipo", fila["tipo_establecimiento"])
            c2.metric("Riesgo", "—" if pd.isna(fila["riesgo"]) else int(fila["riesgo"]))
            c3.metric("Inspecciones", len(historial))
            c4.metric("Fallas", int((historial["resultado"] == "Fail").sum()))

            if ranking is not None and licencia in set(ranking["license_id"]):
                r = ranking[ranking["license_id"] == licencia].iloc[0]
                st.info(f"Probabilidad de falla en la próxima inspección: **{r['probabilidad_falla']:.0%}** "
                        f"(puesto {int(r['prioridad']):,} de {len(ranking):,})")
            st.dataframe(historial, hide_index=True, width="stretch")

            with st.expander("Documento crudo en MongoDB (capa bronce) de la última inspección"):
                doc = documento_mongo(historial.iloc[0]["inspection_id"])
                if doc is None:
                    st.warning("No se pudo conectar a MongoDB.")
                else:
                    st.json(doc)

# ---------------------------------------------------------------------
# 6. Observabilidad del pipeline (tablas de control en PostgreSQL)
# ---------------------------------------------------------------------
with tabs[5]:
    corridas = consultar_postgres("SELECT * FROM control.pipeline_runs ORDER BY inicio DESC LIMIT 30")
    if corridas is None or corridas.empty:
        st.warning("No hay corridas registradas o PostgreSQL no está disponible.")
    else:
        ultima = corridas.iloc[0]
        marca = consultar_postgres("SELECT ultima_fecha FROM control.marca_agua")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Última corrida", f"{'✅' if ultima['estado'] == 'COMPLETED' else '❌'} {ultima['estado']}")
        c2.metric("Duración", f"{ultima['duracion_seg']:.0f} s")
        c3.metric("Modo", ultima["modo"])
        c4.metric("Marca de agua", str(marca.iloc[0, 0]) if marca is not None and not marca.empty else "—")
        st.markdown(f"Detalle de cada corrida, logs y artefactos en la **[UI de Prefect]({config.PREFECT_UI_URL})**.")

        historial = corridas.sort_values("inicio")
        historial["corrida"] = historial["inicio"].dt.strftime("%d-%b %H:%M") + " (" + historial["modo"] + ")"
        fig = px.bar(historial, x="corrida", y="duracion_seg", color_discrete_sequence=[AZUL],
                     hover_data=["estado", "registros_extraidos"],
                     labels={"corrida": "", "duracion_seg": "Duración (s)"}, title="Duración de las corridas")
        fig.update_xaxes(type="category")
        fig.update_layout(bargap=0.5)
        st.plotly_chart(estilo(fig, 300), width="stretch")

        col1, col2 = st.columns(2)
        tiempos = consultar_postgres(f"SELECT tarea, segundos FROM control.tiempos_tareas "
                                     f"WHERE run_id = '{ultima['run_id']}'")
        if tiempos is not None and not tiempos.empty:
            fig = px.bar(tiempos.sort_values("segundos"), x="segundos", y="tarea", orientation="h",
                         color_discrete_sequence=[AZUL], title="Tiempo por tarea (última corrida)",
                         labels={"segundos": "Segundos", "tarea": ""})
            col1.plotly_chart(estilo(fig, 360), width="stretch")
        capas = pd.DataFrame({"capa": ["Bronce", "Plata", "Oro"],
                              "mb": [ultima["mb_bronce"], ultima["mb_plata"], ultima["mb_oro"]]})
        fig = px.bar(capas, x="capa", y="mb", color_discrete_sequence=[AZUL], text_auto=".1f",
                     title="Tamaño de cada capa del lakehouse (MB)", labels={"capa": "", "mb": "MB"})
        col2.plotly_chart(estilo(fig, 360), width="stretch")

        st.subheader("Calidad de datos (última corrida)")
        calidad = consultar_postgres(f"SELECT chequeo, valor, critico, ok FROM control.calidad "
                                     f"WHERE run_id = '{ultima['run_id']}'")
        if calidad is not None and not calidad.empty:
            calidad["estado"] = calidad["ok"].map({True: "✅ OK", False: "⚠️ Revisar"})
            st.dataframe(calidad[["estado", "chequeo", "valor", "critico"]], hide_index=True,
                         width="stretch")

        st.subheader("Historial de corridas")
        st.dataframe(corridas.drop(columns=["run_id"]), hide_index=True, width="stretch")

    formatos = leer_oro("comparacion_formatos")
    if formatos is not None:
        st.subheader("¿Por qué Parquet? Mismo contenido en tres formatos")
        col1, col2 = st.columns(2)
        fig = px.bar(formatos, x="formato", y="mb", color_discrete_sequence=[AZUL], text_auto=".2f",
                     title="Tamaño en disco (MB)", labels={"formato": "", "mb": "MB"})
        col1.plotly_chart(estilo(fig, 300), width="stretch")
        fig = px.bar(formatos, x="formato", y="segundos_consulta", color_discrete_sequence=[NARANJA],
                     text_auto=".3f", title="Tiempo de una consulta con DuckDB (s)",
                     labels={"formato": "", "segundos_consulta": "Segundos"})
        col2.plotly_chart(estilo(fig, 300), width="stretch")