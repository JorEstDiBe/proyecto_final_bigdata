# Fase 6 de CRISP DM. Despliegue.
# Dashboard de Streamlit con los resultados de las inspecciones de alimentos de Chicago.
# Los indicadores, el mapa y el modelo salen de la capa oro en Parquet.
# La observabilidad del pipeline sale de las tablas de control de PostgreSQL.
# El documento crudo de cada inspección sale de MongoDB.
import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st
from pymongo import MongoClient
from sqlalchemy import create_engine

sys.path.append(str(Path(__file__).resolve().parent.parent))
from pipeline import config

st.set_page_config(page_title="Inspecciones de alimentos de Chicago", layout="wide")

# Paleta única del dashboard, la misma de la presentación:
# fondo crema, verde salvia como color principal, verde bosque para títulos y camel como acento.
# Los mismos colores están en el tema de .streamlit/config.toml.
SALVIA, CAMEL, BOSQUE, GRIS = "#6b8a68", "#d4a373", "#344e37", "#a19a8f"
TERRACOTA = "#c0653a"
TINTA, TINTA_SUAVE, REJILLA, EJE = "#2e3a2f", "#66705f", "#ece7de", "#d3ccbe"
CREMA, SUPERFICIE = "#f4f1ec", "#fffdf9"
COLOR_OK, COLOR_REVISAR = "#4f7a4c", "#b5652f"

# Cada periodo y cada modelo conserva su color en todas las gráficas.
COLORES_PERIODO = {"Desde jul-2018": SALVIA, "Antes de jul-2018": CAMEL}
COLORES_MODELO = {"Regla actual (nivel de riesgo)": GRIS, "Regresión logística": SALVIA,
                  "Random Forest": CAMEL, "Gradient Boosting": BOSQUE}
COLORES_CORRIDA = {"Completada": SALVIA, "Con error": TERRACOTA}

# La tasa de falla va en verde y la probabilidad de falla en camel.
SECUENCIAL = ["#eef2ea", "#cfdcc9", "#a8c09f", "#7d9f78", "#557a55", "#344e37"]
SECUENCIAL_CORAL = ["#f7ebdd", "#ecd0b0", "#e0b386", "#d4955c", "#b87440", "#8a522a"]
CENTRO_CHICAGO = {"lat": 41.84, "lon": -87.68}
FUENTE = "Open Sans, Segoe UI, Helvetica, Arial, sans-serif"
FUENTE_TITULOS = "League Spartan, Open Sans, Segoe UI, Arial, sans-serif"

# Integrantes del equipo para el encabezado.
INTEGRANTES = ["Carmen Celeste Duran Baez", "Jorge Esteban Diaz Bernal", "Mariana Salas Gutiérrez"]

# Plantilla de Plotly con la paleta para que todas las gráficas se vean iguales.
pio.templates["chicago"] = go.layout.Template(layout=dict(
    font=dict(family=FUENTE, size=13, color=TINTA),
    title=dict(font=dict(family=FUENTE_TITULOS, size=18, color=BOSQUE, weight=700)),
    colorway=[SALVIA, CAMEL, BOSQUE, GRIS],
    paper_bgcolor=SUPERFICIE, plot_bgcolor=SUPERFICIE,
    xaxis=dict(showgrid=False, linecolor=EJE, ticks="outside", tickcolor=EJE, zeroline=False,
               tickfont=dict(color=TINTA_SUAVE), title=dict(font=dict(color=TINTA_SUAVE))),
    yaxis=dict(gridcolor=REJILLA, linecolor=EJE, zeroline=False,
               tickfont=dict(color=TINTA_SUAVE), title=dict(font=dict(color=TINTA_SUAVE))),
    legend=dict(font=dict(color=TINTA_SUAVE)),
    coloraxis=dict(colorbar=dict(outlinewidth=0, thickness=12, tickfont=dict(color=TINTA_SUAVE))),
    hoverlabel=dict(bgcolor=SUPERFICIE, bordercolor=EJE, font=dict(family=FUENTE, color=TINTA)),
    barcornerradius=4, bargap=0.3,
))
pio.templates.default = "plotly_white+chicago"

# Estilos de la página que el tema de Streamlit no cubre.
st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=League+Spartan:wght@600;700;800&family=Open+Sans:wght@400;600;700&display=swap');
.block-container {{ padding-top: 2rem; }}

/* Encabezado con el estilo de la portada: fondo crema, título en verde bosque y franja salvia. */
.encabezado {{
    position: relative; overflow: hidden; background: {SUPERFICIE};
    border: 1px solid {REJILLA}; border-radius: 16px; padding: 2rem 2.4rem 1.6rem 0;
    margin-bottom: 1.4rem; box-shadow: 0 2px 10px rgba(52,78,55,0.06);
}}
.encabezado h1 {{
    font-family: {FUENTE_TITULOS}; color: {BOSQUE}; font-size: 2.6rem; font-weight: 800;
    text-transform: uppercase; line-height: 1.05; letter-spacing: 0.01em;
    margin: 0 0 1.1rem 2.4rem; padding: 0; max-width: 62%;
}}
.franja {{
    display: inline-block; background: {SALVIA}; color: white; font-size: 1.15rem;
    letter-spacing: 0.04em; padding: 0.55rem 2rem 0.55rem 2.4rem; margin-bottom: 1.1rem;
}}
.etapas {{ margin-left: 2.4rem; }}
.etapa {{
    display: inline-block; background: {CREMA}; border: 1px solid {EJE}; color: {BOSQUE};
    border-radius: 999px; padding: 0.2rem 0.85rem; margin: 0.15rem 0.1rem; font-size: 0.82rem; font-weight: 600;
}}
.flecha {{ color: {CAMEL}; margin: 0 0.2rem; font-weight: 700; }}
.integrantes {{
    margin: 1rem 0 0 2.4rem; color: {TINTA_SUAVE}; font-size: 0.82rem;
    text-transform: uppercase; letter-spacing: 0.05em;
}}
/* Círculos decorativos a la derecha con los colores de la paleta. */
.deco {{ position: absolute; border-radius: 50%; }}
.deco.d1 {{ width: 230px; height: 230px; background: {SALVIA}; opacity: 0.22; right: -40px; top: -60px; }}
.deco.d2 {{ width: 150px; height: 150px; background: {CAMEL}; opacity: 0.45; right: 140px; top: 70px; }}
.deco.d3 {{ width: 90px; height: 90px; background: {BOSQUE}; opacity: 0.85; right: 60px; top: 150px; }}

h2, h3 {{ color: {BOSQUE} !important; text-transform: uppercase; letter-spacing: 0.02em; }}

div[data-testid="stMetric"] {{
    background: {SUPERFICIE}; border-left: 5px solid {SALVIA} !important;
    box-shadow: 0 1px 4px rgba(52,78,55,0.07);
}}
[data-testid="stMetricLabel"] p {{
    color: {TINTA_SUAVE}; font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.05em;
}}
div[data-testid="stMetricValue"] {{ font-family: {FUENTE_TITULOS}; color: {BOSQUE}; }}
div[data-testid="stPlotlyChart"] {{
    background: {SUPERFICIE}; border: 1px solid {REJILLA}; border-radius: 14px; padding: 0.5rem;
    box-shadow: 0 1px 4px rgba(52,78,55,0.05);
}}
[role="tab"] p {{
    font-family: {FUENTE_TITULOS}; font-size: 1.05rem; font-weight: 700;
    text-transform: uppercase; letter-spacing: 0.03em;
}}
</style>
""", unsafe_allow_html=True)


def estilo(fig, alto: int = 380):
    # Aplica el mismo tamaño y la misma distribución a todas las gráficas.
    fig.update_layout(height=alto, margin=dict(l=10, r=10, t=85, b=10),
                      title=dict(y=0.98, yanchor="top", x=0.01),
                      legend=dict(orientation="h", yanchor="bottom", y=1.01, x=0, title_text=""))
    return fig


def mostrar(fig, alto: int = 380, donde=st):
    # Dibuja la gráfica con la plantilla propia y no con el tema de Streamlit.
    donde.plotly_chart(estilo(fig, alto), width="stretch", theme=None)


def colorear_estado(valor: str) -> str:
    # Pinta el texto del estado de calidad con su color.
    color = COLOR_OK if valor == "OK" else COLOR_REVISAR
    return f"color: {color}; font-weight: 600"


# Acceso a los datos con caché para no releerlos en cada interacción.

@st.cache_data(ttl=600)
def leer_oro(nombre: str) -> pd.DataFrame | None:
    # Lee una tabla de la capa oro si existe.
    ruta = config.GOLD_DIR / f"{nombre}.parquet"
    return pd.read_parquet(ruta) if ruta.exists() else None


@st.cache_data(ttl=600)
def consultar_plata(sql: str, parametros: list | None = None) -> pd.DataFrame:
    # Consulta los Parquet de la capa plata con DuckDB sin cargarlos completos a memoria.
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
    # Crea la conexión a PostgreSQL una sola vez.
    url = f"postgresql+psycopg2://{config.PG_USER}:{config.PG_PASS}@{config.PG_HOST}:{config.PG_PORT}/{config.PG_DB}"
    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=60)
def consultar_postgres(sql: str) -> pd.DataFrame | None:
    # Devuelve el resultado de la consulta o None si PostgreSQL no responde.
    try:
        return pd.read_sql(sql, motor_postgres())
    except Exception:
        return None


def documento_mongo(inspection_id: int) -> dict | None:
    # Trae el documento crudo de una inspección tal como llegó de la API.
    try:
        cliente = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=3000)
        doc = cliente[config.MONGO_DB][config.MONGO_COLECCION].find_one({"_id": int(inspection_id)})
        cliente.close()
        return doc
    except Exception:
        return None


@st.cache_data
def geojson_areas() -> dict | None:
    # Lee los polígonos de las áreas comunitarias para el mapa.
    if not config.AREAS_GEOJSON.exists():
        return None
    datos = json.loads(config.AREAS_GEOJSON.read_text(encoding="utf-8"))
    for f in datos["features"]:   # Los nombres en la capa plata están en mayúsculas.
        props = {k.lower(): v for k, v in f["properties"].items()}
        f["properties"]["area"] = str(props.get("community", "")).upper()
    return datos


# Encabezado con las etapas del pipeline.

etapas = ["API SODA", "MongoDB (bronce)", "Parquet y PostgreSQL (plata)", "DuckDB (oro)", "Modelo"]
flujo = '<span class="flecha">&rsaquo;</span>'.join(f'<span class="etapa">{e}</span>' for e in etapas)
st.markdown(f"""
<div class="encabezado">
  <span class="deco d1"></span><span class="deco d2"></span><span class="deco d3"></span>
  <h1>Inspecciones de alimentos en Chicago</h1>
  <div class="franja">BIG DATA TOOLS · Pipeline orquestado con Prefect</div>
  <div class="etapas">{flujo}</div>
  <div class="integrantes">{" · ".join(INTEGRANTES)}</div>
</div>
""", unsafe_allow_html=True)

mensual = leer_oro("tasa_falla_mensual")
if mensual is None:
    st.info("Aún no hay datos. Corra primero el pipeline:  `python -m pipeline.flujo`")
    st.stop()

periodo_sel = st.radio("Periodo del código de alimentos", ["Desde jul-2018", "Antes de jul-2018"],
                       horizontal=True,
                       help="En julio de 2018 Chicago cambió el código de alimentos y la forma de clasificar "
                            "las violaciones, por eso los análisis se separan por periodo.")
COLOR_SEL = COLORES_PERIODO[periodo_sel]

tabs = st.tabs(["Resumen", "Factores de riesgo", "Mapa", "Modelo y prioridad",
                "Establecimiento", "Observabilidad"])

# Pestaña 1 con el resumen.
with tabs[0]:
    resultados = leer_oro("resultados")
    ranking = leer_oro("ranking_prioridad")
    del_periodo = mensual[mensual["periodo"] == periodo_sel]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Inspecciones totales", f"{int(resultados['inspecciones'].sum()):,}", border=True)
    c2.metric(f"Tasa de falla ({periodo_sel.lower()})",
              f"{100 * del_periodo['fallas'].sum() / max(1, del_periodo['evaluadas'].sum()):.1f} %", border=True)
    c3.metric("Establecimientos activos", f"{len(ranking):,}" if ranking is not None else "—", border=True)
    c4.metric("Último mes con datos", mensual["mes"].max().strftime("%b %Y"), border=True)

    fig = px.line(mensual, x="mes", y="tasa_falla", color="periodo", color_discrete_map=COLORES_PERIODO,
                  labels={"mes": "", "tasa_falla": "Tasa de falla (%)", "periodo": ""},
                  title="Tasa de falla mensual (inspecciones Pass / Pass w/ Conditions / Fail)",
                  hover_data={"evaluadas": ":,", "fallas": ":,.0f"})
    fig.update_traces(line_width=2)
    corte = pd.Timestamp(config.FECHA_CAMBIO_CODIGO)
    fig.add_shape(type="line", x0=corte, x1=corte, y0=0, y1=1, yref="paper", line=dict(color=GRIS, dash="dot"))
    fig.add_annotation(x=corte, y=1, yref="paper", text="Nuevo código (jul-2018)", showarrow=False,
                       yanchor="bottom", font=dict(color=TINTA_SUAVE))
    mostrar(fig)

    res = resultados[resultados["periodo"] == periodo_sel].sort_values("inspecciones")
    fig = px.bar(res, x="inspecciones", y="resultado", orientation="h", color_discrete_sequence=[COLOR_SEL],
                 title=f"Resultados de las inspecciones ({periodo_sel.lower()})",
                 labels={"inspecciones": "Inspecciones", "resultado": ""})
    mostrar(fig, 320)

# Pestaña 2 con los factores de riesgo.
with tabs[1]:
    categorias = leer_oro("tasa_falla_categoria")
    dimension = st.selectbox("Comparar la tasa de falla por", categorias["dimension"].unique())
    datos = categorias[categorias["dimension"] == dimension].sort_values("tasa_falla")
    fig = px.bar(datos, x="tasa_falla", y="categoria", color="periodo", barmode="group", orientation="h",
                 color_discrete_map=COLORES_PERIODO, hover_data={"evaluadas": ":,"},
                 labels={"tasa_falla": "Tasa de falla (%)", "categoria": ""},
                 title=f"Tasa de falla por {dimension.lower()}")
    fig.update_layout(bargroupgap=0.08)
    mostrar(fig, 120 + 28 * datos["categoria"].nunique())

    st.subheader("Violaciones más frecuentes")
    top = leer_oro("top_violaciones")
    top = top[top["periodo"] == periodo_sel].nlargest(10, "veces").sort_values("veces")
    top["etiqueta"] = top["numero"].astype(str) + ". " + top["descripcion"].str.slice(0, 60)
    fig = px.bar(top, x="veces", y="etiqueta", orientation="h", color_discrete_sequence=[COLOR_SEL],
                 hover_data={"gravedad": True, "pct_inspecciones_fallidas": ":.1f", "etiqueta": False},
                 labels={"veces": "Veces registrada", "etiqueta": "",
                         "pct_inspecciones_fallidas": "% en inspecciones fallidas"},
                 title=f"Top 10 violaciones ({periodo_sel.lower()})")
    mostrar(fig, 420)
    st.dataframe(top.sort_values("veces", ascending=False)[
        ["numero", "descripcion", "gravedad", "veces", "pct_inspecciones_fallidas"]],
        hide_index=True, width="stretch")

# Pestaña 3 con el mapa.
with tabs[2]:
    areas = leer_oro("tasa_falla_area")
    geo = geojson_areas()
    if geo is not None and areas is not None and not areas.empty:
        datos = areas[(areas["periodo"] == periodo_sel) & (areas["evaluadas"] >= 30)]
        fig = px.choropleth_map(datos, geojson=geo, locations="area_comunitaria", featureidkey="properties.area",
                                color="tasa_falla", color_continuous_scale=SECUENCIAL, center=CENTRO_CHICAGO,
                                zoom=9.2, opacity=0.8, map_style="carto-positron",
                                hover_data={"evaluadas": ":,", "fallas": ":,.0f"},
                                labels={"tasa_falla": "Tasa de falla (%)", "area_comunitaria": "Área"},
                                title=f"Tasa de falla por área comunitaria ({periodo_sel.lower()})")
        fig.update_traces(marker_line_color=SUPERFICIE, marker_line_width=1)
        mostrar(fig, 620)
        st.caption("Solo áreas con al menos 30 inspecciones evaluadas.")
    else:
        st.warning("No hay polígonos de áreas comunitarias; se muestra solo el mapa de establecimientos.")

    ranking = leer_oro("ranking_prioridad")
    if ranking is not None:
        n = st.slider("Establecimientos de mayor prioridad a mostrar", 50, 1000, 200, step=50)
        puntos = ranking.head(n).dropna(subset=["latitud", "longitud"])
        fig = px.scatter_map(puntos, lat="latitud", lon="longitud", color="probabilidad_falla",
                             color_continuous_scale=SECUENCIAL_CORAL[1:], center=CENTRO_CHICAGO, zoom=9.2,
                             map_style="carto-positron", hover_name="nombre",
                             hover_data={"prioridad": True, "tipo_establecimiento": True, "latitud": False,
                                         "longitud": False, "probabilidad_falla": ":.2f"},
                             labels={"probabilidad_falla": "Prob. de falla"},
                             title=f"Top {n} establecimientos para la próxima ronda de inspección")
        fig.update_traces(marker_size=9, marker_opacity=0.85)
        mostrar(fig, 560)

# Pestaña 4 con el modelo y la lista de prioridad.
with tabs[3]:
    metricas = leer_oro("modelo/metricas")
    if metricas is None:
        st.info("El modelo aún no se ha entrenado.")
    else:
        mejor = metricas[metricas["mejor"]].iloc[0]
        regla = metricas[metricas["modelo"].str.startswith("Regla")].iloc[0]
        c1, c2, c3 = st.columns(3)
        c1.metric("Mejor modelo", mejor["modelo"], border=True)
        c2.metric("Fallas encontradas revisando el 20 % de mayor riesgo", f"{100 * mejor['captura_top20']:.1f} %",
                  delta=f"{100 * (mejor['captura_top20'] - regla['captura_top20']):+.1f} pts vs. regla actual",
                  border=True)
        c3.metric("ROC-AUC / PR-AUC", f"{mejor['roc_auc']:.3f} / {mejor['pr_auc']:.3f}", border=True)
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

        # La regla actual va punteada para distinguirla de los modelos sin depender solo del color.
        curvas = leer_oro("modelo/curvas")
        captura = curvas[curvas["curva"] == "Captura"]
        fig = px.line(captura, x="x", y="y", color="modelo", color_discrete_map=COLORES_MODELO,
                      labels={"x": "% de establecimientos inspeccionados", "y": "% de fallas encontradas"},
                      title="Curva de captura: ¿cuántas fallas encuentro si inspecciono primero a los de mayor riesgo?")
        fig.add_trace(go.Scatter(x=[0, 100], y=[0, 100], mode="lines", name="Al azar",
                                 line=dict(color=EJE, dash="dash", width=1)))
        fig.add_shape(type="line", x0=20, x1=20, y0=0, y1=100, line=dict(color=GRIS, dash="dot"))
        fig.update_traces(line_width=2, selector=dict(type="scatter"))
        fig.update_traces(line_width=1, selector=dict(name="Al azar"))
        fig.update_traces(line_dash="dot", selector=dict(name="Regla actual (nivel de riesgo)"))
        mostrar(fig, 440)

        col1, col2 = st.columns(2)
        roc = curvas[curvas["curva"] == "ROC"]
        fig = px.line(roc, x="x", y="y", color="modelo", color_discrete_map=COLORES_MODELO, title="Curva ROC",
                      labels={"x": "Tasa de falsos positivos", "y": "Tasa de verdaderos positivos"})
        fig.update_traces(line_width=2)
        fig.update_traces(line_dash="dot", selector=dict(name="Regla actual (nivel de riesgo)"))
        mostrar(fig, 380, col1)
        importancia = leer_oro("modelo/importancia").sort_values("importancia")
        fig = px.bar(importancia, x="importancia", y="variable", orientation="h", color_discrete_sequence=[SALVIA],
                     error_x="desviacion", title=f"Importancia de variables ({mejor['modelo']})",
                     labels={"importancia": "Caída del ROC-AUC al permutar", "variable": ""})
        fig.update_traces(error_x_color=TINTA_SUAVE, error_x_thickness=1)
        mostrar(fig, 380, col2)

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
                         "Probabilidad de falla", min_value=0, max_value=1, format="%.2f", color=CAMEL)})
        st.download_button("Descargar lista completa (CSV)", filtrado.to_csv(index=False).encode("utf-8"),
                           "lista_prioridad.csv", "text/csv", type="primary")

# Pestaña 5 con la ficha de un establecimiento y su documento crudo de MongoDB.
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
            c1.metric("Tipo", fila["tipo_establecimiento"], border=True)
            c2.metric("Riesgo", "—" if pd.isna(fila["riesgo"]) else int(fila["riesgo"]), border=True)
            c3.metric("Inspecciones", len(historial), border=True)
            c4.metric("Fallas", int((historial["resultado"] == "Fail").sum()), border=True)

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

# Pestaña 6 con la observabilidad del pipeline.
with tabs[5]:
    corridas = consultar_postgres("SELECT * FROM control.pipeline_runs ORDER BY inicio DESC LIMIT 30")
    if corridas is None or corridas.empty:
        st.warning("No hay corridas registradas o PostgreSQL no está disponible.")
    else:
        ultima = corridas.iloc[0]
        marca = consultar_postgres("SELECT ultima_fecha FROM control.marca_agua")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Última corrida", ultima["estado"], border=True)
        c2.metric("Duración", f"{ultima['duracion_seg']:.0f} s", border=True)
        c3.metric("Modo", ultima["modo"], border=True)
        c4.metric("Marca de agua", str(marca.iloc[0, 0]) if marca is not None and not marca.empty else "—",
                  border=True)
        st.markdown(f"Detalle de cada corrida, logs y artefactos en la **[UI de Prefect]({config.PREFECT_UI_URL})**.")

        # Las corridas que no terminaron bien se pintan en coral.
        historial = corridas.sort_values("inicio")
        historial["corrida"] = historial["inicio"].dt.strftime("%d-%b %H:%M") + " (" + historial["modo"] + ")"
        historial["resultado"] = historial["estado"].eq("COMPLETED").map({True: "Completada", False: "Con error"})
        fig = px.bar(historial, x="corrida", y="duracion_seg", color="resultado",
                     color_discrete_map=COLORES_CORRIDA, hover_data=["estado", "registros_extraidos"],
                     labels={"corrida": "", "duracion_seg": "Duración (s)", "resultado": ""},
                     title="Duración de las corridas")
        fig.update_xaxes(type="category", categoryorder="array", categoryarray=historial["corrida"])
        fig.update_layout(bargap=0.5)
        mostrar(fig, 300)

        col1, col2 = st.columns(2)
        tiempos = consultar_postgres(f"SELECT tarea, segundos FROM control.tiempos_tareas "
                                     f"WHERE run_id = '{ultima['run_id']}'")
        if tiempos is not None and not tiempos.empty:
            fig = px.bar(tiempos.sort_values("segundos"), x="segundos", y="tarea", orientation="h",
                         color_discrete_sequence=[SALVIA], title="Tiempo por tarea (última corrida)",
                         labels={"segundos": "Segundos", "tarea": ""})
            mostrar(fig, 360, col1)
        capas = pd.DataFrame({"capa": ["Bronce", "Plata", "Oro"],
                              "mb": [ultima["mb_bronce"], ultima["mb_plata"], ultima["mb_oro"]]})
        fig = px.bar(capas, x="capa", y="mb", color_discrete_sequence=[SALVIA], text_auto=".1f",
                     title="Tamaño de cada capa del lakehouse (MB)", labels={"capa": "", "mb": "MB"})
        fig.update_traces(textposition="outside", textfont_color=TINTA_SUAVE, cliponaxis=False)
        mostrar(fig, 360, col2)

        st.subheader("Calidad de datos (última corrida)")
        calidad = consultar_postgres(f"SELECT chequeo, valor, critico, ok FROM control.calidad "
                                     f"WHERE run_id = '{ultima['run_id']}'")
        if calidad is not None and not calidad.empty:
            calidad["estado"] = calidad["ok"].map({True: "OK", False: "Revisar"})
            tabla = calidad[["estado", "chequeo", "valor", "critico"]]
            st.dataframe(tabla.style.map(colorear_estado, subset=["estado"]), hide_index=True,
                         width="stretch")

        st.subheader("Historial de corridas")
        st.dataframe(corridas.drop(columns=["run_id"]), hide_index=True, width="stretch")

    formatos = leer_oro("comparacion_formatos")
    if formatos is not None:
        st.subheader("¿Por qué Parquet? Mismo contenido en tres formatos")
        col1, col2 = st.columns(2)
        fig = px.bar(formatos, x="formato", y="mb", color_discrete_sequence=[SALVIA], text_auto=".2f",
                     title="Tamaño en disco (MB)", labels={"formato": "", "mb": "MB"})
        fig.update_traces(textposition="outside", textfont_color=TINTA_SUAVE, cliponaxis=False)
        mostrar(fig, 300, col1)
        fig = px.bar(formatos, x="formato", y="segundos_consulta", color_discrete_sequence=[CAMEL],
                     text_auto=".3f", title="Tiempo de una consulta con DuckDB (s)",
                     labels={"formato": "", "segundos_consulta": "Segundos"})
        fig.update_traces(textposition="outside", textfont_color=TINTA_SUAVE, cliponaxis=False)
        mostrar(fig, 300, col2)