# Fase 6 de CRISP DM. Despliegue.
# Guarda en disco las evidencias de cada corrida del pipeline.
# En la carpeta graficas quedan los PNG y en la carpeta tablas los CSV.
# En la carpeta consultas queda la salida de las consultas SQL y el resumen de MongoDB.
# En la carpeta logs queda el log de la corrida y en resumen.md los números principales.
# Cada bloque tiene su propio try para que una parte que falle no detenga las demás.
import json
import logging
import traceback
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # Dibuja sin pantalla porque corre dentro de Docker.
import matplotlib.pyplot as plt
import pandas as pd

from pipeline import config

AZUL, NARANJA, GRIS = "#2a6fdb", "#e8833a", "#8a8f98"
FORMATO_LOG = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"


# Funciones de apoyo.

def crear_carpeta_evidencias(nombre: str | None = None) -> Path:
    # Crea la carpeta de la corrida con sus subcarpetas.
    carpeta = config.EVIDENCIAS_DIR / (nombre or f"{datetime.now():%Y%m%d_%H%M%S}")
    for sub in ["graficas", "tablas", "consultas", "logs"]:
        (carpeta / sub).mkdir(parents=True, exist_ok=True)
    return carpeta


def iniciar_log_archivo(carpeta: Path) -> logging.Handler:
    # Copia los logs de Prefect del flujo y de las tareas a un archivo.
    # Devuelve el handler para quitarlo al terminar la corrida.
    handler = logging.FileHandler(carpeta / "logs" / "pipeline.log", encoding="utf-8")
    handler.setFormatter(logging.Formatter(FORMATO_LOG))
    handler.setLevel(logging.INFO)
    for nombre in ["prefect.flow_runs", "prefect.task_runs", "pipeline"]:
        logging.getLogger(nombre).addHandler(handler)
    return handler


def cerrar_log_archivo(handler: logging.Handler) -> None:
    # Quita el archivo de log al terminar la corrida.
    for nombre in ["prefect.flow_runs", "prefect.task_runs", "pipeline"]:
        logging.getLogger(nombre).removeHandler(handler)
    handler.close()


def _tabla_md(df: pd.DataFrame) -> str:
    # Convierte un DataFrame en una tabla de Markdown.
    filas = ["| " + " | ".join(map(str, df.columns)) + " |", "|" + "---|" * len(df.columns)]
    filas += ["| " + " | ".join(map(str, fila)) + " |" for fila in df.itertuples(index=False)]
    return "\n".join(filas)


def _leer(ruta: Path) -> pd.DataFrame | None:
    # Lee un Parquet si existe.
    return pd.read_parquet(ruta) if ruta.exists() else None


def _guardar_figura(fig, carpeta: Path, nombre: str, generados: list) -> None:
    # Guarda una figura como PNG en la carpeta graficas.
    ruta = carpeta / "graficas" / f"{nombre}.png"
    fig.tight_layout()
    fig.savefig(ruta, dpi=150)
    plt.close(fig)
    generados.append(ruta.name)


def _guardar_csv(df: pd.DataFrame, carpeta: Path, nombre: str, generados: list) -> None:
    # Guarda una tabla como CSV en la carpeta tablas.
    ruta = carpeta / "tablas" / f"{nombre}.csv"
    df.to_csv(ruta, index=False, encoding="utf-8-sig")  # Con esta codificación Excel muestra bien las tildes.
    generados.append(ruta.name)


def _barras_h(df, x, y, titulo, xlabel, color=AZUL, fmt="{:.1f}"):
    # Dibuja barras horizontales con el valor al final de cada barra.
    fig, ax = plt.subplots(figsize=(9, max(3, 0.4 * len(df) + 1)))
    barras = ax.barh(df[y].astype(str), df[x], color=color)
    ax.bar_label(barras, labels=[fmt.format(v) for v in df[x]], padding=3, fontsize=8)
    ax.invert_yaxis()
    ax.set_title(titulo)
    ax.set_xlabel(xlabel)
    ax.spines[["top", "right"]].set_visible(False)
    return fig


# Gráficas de la capa oro con los resultados del análisis.

def graficas_oro(carpeta: Path, generados: list) -> None:
    # Dibuja las tasas de falla, los resultados, las violaciones y la comparación de formatos.
    oro = config.GOLD_DIR

    mensual = _leer(oro / "tasa_falla_mensual.parquet")
    if mensual is not None and not mensual.empty:
        mensual["mes"] = pd.to_datetime(mensual["mes"])
        mensual = mensual.sort_values("mes")
        fig, ax = plt.subplots(figsize=(11, 4))
        ax.plot(mensual["mes"], mensual["tasa_falla"], color=AZUL, linewidth=1.5)
        ax.axvline(pd.Timestamp(config.FECHA_CAMBIO_CODIGO), color=NARANJA, linestyle="--",
                   label="Nuevo código de alimentos (jul-2018)")
        ax.set_title("Tasa de falla mensual de las inspecciones (%)")
        ax.set_ylabel("% de inspecciones con 'Fail'")
        ax.legend()
        ax.spines[["top", "right"]].set_visible(False)
        _guardar_figura(fig, carpeta, "01_tasa_falla_mensual", generados)
        _guardar_csv(mensual, carpeta, "tasa_falla_mensual", generados)

    categoria = _leer(oro / "tasa_falla_categoria.parquet")
    if categoria is not None and not categoria.empty:
        # Se suman los dos periodos del código para tener una tasa por categoría.
        tabla = (categoria.groupby(["dimension", "categoria"], as_index=False)[["evaluadas", "fallas"]].sum()
                 .assign(tasa_falla=lambda d: 100 * d["fallas"] / d["evaluadas"]))
        _guardar_csv(tabla, carpeta, "tasa_falla_por_categoria", generados)
        for i, dimension in enumerate(["Tipo de establecimiento", "Nivel de riesgo", "Tipo de inspección"]):
            sub = tabla[(tabla["dimension"] == dimension) & (tabla["evaluadas"] >= 100)]
            sub = sub.sort_values("tasa_falla", ascending=False).head(15)
            if not sub.empty:
                fig = _barras_h(sub, "tasa_falla", "categoria", f"Tasa de falla por {dimension.lower()} (%)",
                                "% de inspecciones con 'Fail'")
                _guardar_figura(fig, carpeta, f"02{chr(97 + i)}_tasa_falla_{dimension.lower().replace(' ', '_')}",
                                generados)

    area = _leer(oro / "tasa_falla_area.parquet")
    if area is not None and not area.empty:
        tabla = (area.groupby("area_comunitaria", as_index=False)[["evaluadas", "fallas"]].sum()
                 .assign(tasa_falla=lambda d: 100 * d["fallas"] / d["evaluadas"]))
        tabla = tabla[tabla["evaluadas"] >= 200].sort_values("tasa_falla", ascending=False)
        _guardar_csv(tabla, carpeta, "tasa_falla_por_area_comunitaria", generados)
        fig = _barras_h(tabla.head(15), "tasa_falla", "area_comunitaria",
                        "Las 15 áreas comunitarias con mayor tasa de falla (%)", "% de inspecciones con 'Fail'")
        _guardar_figura(fig, carpeta, "03_tasa_falla_area_comunitaria", generados)

    resultados = _leer(oro / "resultados.parquet")
    if resultados is not None and not resultados.empty:
        tabla = (resultados.groupby("resultado", as_index=False)["inspecciones"].sum()
                 .sort_values("inspecciones", ascending=False))
        fig = _barras_h(tabla, "inspecciones", "resultado", "Resultado de las inspecciones", "Inspecciones",
                        fmt="{:,.0f}")
        _guardar_figura(fig, carpeta, "04_resultados_inspecciones", generados)

    violaciones = _leer(oro / "top_violaciones.parquet")
    if violaciones is not None and not violaciones.empty:
        # Se suman los dos periodos del código por número y descripción.
        top = (violaciones.groupby(["numero", "descripcion"], as_index=False)["veces"].sum()
               .sort_values("veces", ascending=False).head(10))
        top["etiqueta"] = top["numero"].astype(str) + ". " + top["descripcion"].str.slice(0, 55)
        fig = _barras_h(top, "veces", "etiqueta", "Las 10 violaciones más frecuentes", "Veces registrada",
                        color=NARANJA, fmt="{:,.0f}")
        _guardar_figura(fig, carpeta, "05_top_violaciones", generados)
        _guardar_csv(violaciones.sort_values("veces", ascending=False).head(30), carpeta, "top_30_violaciones",
                     generados)

    formatos = _leer(oro / "comparacion_formatos.parquet")
    if formatos is not None and not formatos.empty:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 4))
        b1 = ax1.bar(formatos["formato"], formatos["mb"], color=AZUL)
        ax1.bar_label(b1, labels=[f"{v:.1f}" for v in formatos["mb"]])
        ax1.set_title("Tamaño en disco (MB)")
        b2 = ax2.bar(formatos["formato"], formatos["segundos_consulta"], color=NARANJA)
        ax2.bar_label(b2, labels=[f"{v:.3f}" for v in formatos["segundos_consulta"]])
        ax2.set_title("Tiempo de una consulta con DuckDB (s)")
        for ax in (ax1, ax2):
            ax.spines[["top", "right"]].set_visible(False)
        fig.suptitle("Mismo contenido en tres formatos: CSV vs JSON vs Parquet")
        _guardar_figura(fig, carpeta, "06_comparacion_formatos", generados)
        _guardar_csv(formatos, carpeta, "comparacion_formatos", generados)


# Gráficas del modelo.

def graficas_modelo(carpeta: Path, generados: list) -> None:
    # Dibuja las métricas, las curvas, la importancia de variables y el mapa de riesgo.
    carpeta_modelo = config.GOLD_DIR / "modelo"

    metricas = _leer(carpeta_modelo / "metricas.parquet")
    if metricas is not None and not metricas.empty:
        _guardar_csv(metricas, carpeta, "metricas_modelos", generados)
        columnas = [("roc_auc", "ROC-AUC"), ("pr_auc", "PR-AUC"), ("captura_top20", "Captura top 20 %")]
        fig, ax = plt.subplots(figsize=(10, 4.5))
        ancho = 0.8 / len(metricas)
        for i, (_, fila) in enumerate(metricas.iterrows()):
            posiciones = [j + i * ancho for j in range(len(columnas))]
            barras = ax.bar(posiciones, [fila[c] for c, _ in columnas], width=ancho,
                            label=fila["modelo"] + (" ★" if fila.get("mejor") else ""))
            ax.bar_label(barras, labels=[f"{fila[c]:.3f}" for c, _ in columnas], fontsize=7, padding=2)
        ax.set_xticks([j + ancho * (len(metricas) - 1) / 2 for j in range(len(columnas))])
        ax.set_xticklabels([n for _, n in columnas])
        ax.set_ylim(0, 1)
        ax.set_title("Modelos vs. regla actual en el periodo de prueba")
        ax.legend(fontsize=8, loc="upper right")
        ax.spines[["top", "right"]].set_visible(False)
        _guardar_figura(fig, carpeta, "07_metricas_modelos", generados)

    curvas = _leer(carpeta_modelo / "curvas.parquet")
    if curvas is not None and not curvas.empty:
        for curva, archivo, xlabel, ylabel in [
            ("Captura", "08_curva_captura", "% de establecimientos inspeccionados (de mayor a menor riesgo)",
             "% de fallas encontradas"),
            ("ROC", "09_curva_roc", "Tasa de falsos positivos", "Tasa de verdaderos positivos"),
        ]:
            sub = curvas[curvas["curva"] == curva]
            if sub.empty:
                continue
            fig, ax = plt.subplots(figsize=(7, 5))
            for modelo, datos in sub.groupby("modelo"):
                ax.plot(datos["x"], datos["y"], label=modelo,
                        linestyle="--" if modelo.startswith("Regla") else "-")
            limite = 100 if curva == "Captura" else 1
            ax.plot([0, limite], [0, limite], color=GRIS, linewidth=0.8, label="Azar")
            if curva == "Captura":
                ax.axvline(20, color=GRIS, linestyle=":", linewidth=0.8)
            ax.set_title(f"Curva {curva}")
            ax.set_xlabel(xlabel)
            ax.set_ylabel(ylabel)
            ax.legend(fontsize=8)
            ax.spines[["top", "right"]].set_visible(False)
            _guardar_figura(fig, carpeta, archivo, generados)

    importancia = _leer(carpeta_modelo / "importancia.parquet")
    if importancia is not None and not importancia.empty:
        top = importancia.sort_values("importancia", ascending=False).head(13)
        fig = _barras_h(top, "importancia", "variable", "Importancia de las variables (permutación, ROC-AUC)",
                        "Caída del ROC-AUC al permutar la variable", fmt="{:.4f}")
        _guardar_figura(fig, carpeta, "10_importancia_variables", generados)
        _guardar_csv(importancia, carpeta, "importancia_variables", generados)

    ranking = _leer(config.GOLD_DIR / "ranking_prioridad.parquet")
    if ranking is not None and not ranking.empty:
        _guardar_csv(ranking.head(100), carpeta, "ranking_prioridad_top100", generados)
        puntos = ranking.dropna(subset=["latitud", "longitud"])
        if not puntos.empty:
            fig, ax = plt.subplots(figsize=(7, 8))
            mapa = ax.scatter(puntos["longitud"], puntos["latitud"], c=puntos["probabilidad_falla"],
                              cmap="RdYlGn_r", s=3, alpha=0.6)
            fig.colorbar(mapa, ax=ax, label="Probabilidad de falla en la próxima inspección")
            ax.set_title("Establecimientos activos según su riesgo de falla")
            ax.set_xlabel("Longitud")
            ax.set_ylabel("Latitud")
            ax.set_aspect("equal", adjustable="datalim")
            _guardar_figura(fig, carpeta, "11_mapa_riesgo", generados)


# Observabilidad con las tablas de control de PostgreSQL y el conteo de MongoDB.

def _consultar_postgres(sql: str) -> pd.DataFrame:
    # Ejecuta una consulta en PostgreSQL y devuelve un DataFrame.
    from pipeline.conexiones import conectar_postgres
    conn = conectar_postgres()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            columnas = [c.name for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columnas)
    finally:
        conn.close()


def _dividir_consultas(texto: str) -> list[tuple[str, str]]:
    # Separa el archivo SQL en pares de título y consulta.
    # El título es el comentario que va antes de cada consulta.
    consultas, titulo, lineas = [], "", []
    for linea in texto.splitlines():
        if linea.strip().startswith("--"):
            if not lineas:
                titulo = linea.strip("- ").strip() or titulo
            continue
        if not lineas and not linea.strip():
            continue  # Se saltan las líneas en blanco entre consultas.
        lineas.append(linea)
        if linea.rstrip().endswith(";"):
            sql = "\n".join(lineas).strip()
            if sql.strip(";").strip():
                consultas.append((titulo, sql))
            lineas = []
    return consultas


def evidencias_postgres(carpeta: Path, generados: list, run_id: str | None = None) -> None:
    # Corre las consultas de evidencia y grafica los tiempos y el tamaño de las capas.
    archivo_sql = config.BASE_DIR / "docs" / "consultas_evidencia.sql"
    salida = []
    for titulo, sql in _dividir_consultas(archivo_sql.read_text(encoding="utf-8")):
        try:
            df = _consultar_postgres(sql)
            salida.append(f"### {titulo}\n{sql}\n\n{df.to_string(index=False)}\n")
        except Exception as e:  # Una consulta con error no detiene las demás.
            salida.append(f"### {titulo}\n{sql}\n\nERROR: {e}\n")
    (carpeta / "consultas" / "consultas_postgres.txt").write_text("\n".join(salida), encoding="utf-8")
    generados.append("consultas_postgres.txt")

    corridas = _consultar_postgres("SELECT * FROM control.pipeline_runs ORDER BY inicio DESC")
    _guardar_csv(corridas, carpeta, "historial_corridas", generados)
    if corridas.empty:
        return
    run_id = run_id or corridas.iloc[0]["run_id"]

    tiempos = _consultar_postgres(f"SELECT tarea, segundos::float AS segundos FROM control.tiempos_tareas "
                                  f"WHERE run_id = '{run_id}' ORDER BY segundos DESC")
    if not tiempos.empty:
        _guardar_csv(tiempos, carpeta, "tiempos_tareas", generados)
        fig = _barras_h(tiempos, "segundos", "tarea", "Tiempo por tarea de la corrida (s)", "Segundos",
                        fmt="{:.1f}")
        _guardar_figura(fig, carpeta, "12_tiempos_tareas", generados)

    calidad = _consultar_postgres(f"SELECT chequeo, valor, critico, ok FROM control.calidad "
                                  f"WHERE run_id = '{run_id}'")
    if not calidad.empty:
        _guardar_csv(calidad, carpeta, "calidad_datos", generados)

    fila = corridas[corridas["run_id"] == run_id]
    if not fila.empty and fila.iloc[0]["mb_bronce"] is not None:
        f = fila.iloc[0]
        capas = pd.DataFrame({"capa": ["Bronce", "Plata", "Oro"],
                              "mb": [float(f["mb_bronce"]), float(f["mb_plata"]), float(f["mb_oro"])]})
        fig, ax = plt.subplots(figsize=(6, 4))
        barras = ax.bar(capas["capa"], capas["mb"], color=[GRIS, AZUL, NARANJA])
        ax.bar_label(barras, labels=[f"{v:.1f} MB" for v in capas["mb"]])
        ax.set_title("Tamaño de cada capa del lakehouse")
        ax.spines[["top", "right"]].set_visible(False)
        _guardar_figura(fig, carpeta, "13_tamano_capas", generados)

    if len(corridas) > 1:
        historial = corridas.sort_values("inicio")
        etiquetas = pd.to_datetime(historial["inicio"]).dt.strftime("%d-%b %H:%M") + "\n" + historial["modo"]
        fig, ax = plt.subplots(figsize=(max(6, 0.7 * len(historial)), 4))
        colores = [AZUL if e == "COMPLETED" else "#d64545" for e in historial["estado"]]
        barras = ax.bar(etiquetas, historial["duracion_seg"].astype(float), color=colores)
        ax.bar_label(barras, labels=[f"{float(v):.0f}" for v in historial["duracion_seg"]], fontsize=8)
        ax.set_title("Duración de las corridas (s). Rojo = fallida")
        ax.tick_params(axis="x", labelsize=7)
        ax.spines[["top", "right"]].set_visible(False)
        _guardar_figura(fig, carpeta, "14_historial_corridas", generados)


def evidencias_mongo(carpeta: Path, generados: list) -> None:
    # Guarda el conteo de documentos y un documento crudo de ejemplo.
    from pipeline.conexiones import conectar_mongo
    cliente = conectar_mongo()
    try:
        coleccion = cliente[config.MONGO_DB][config.MONGO_COLECCION]
        ejemplo = coleccion.find_one({"ubicacion": {"$exists": True}}) or {}
        datos = {
            "coleccion": f"{config.MONGO_DB}.{config.MONGO_COLECCION}",
            "documentos": coleccion.count_documents({}),
            "con_ubicacion_geojson": coleccion.count_documents({"ubicacion": {"$exists": True}}),
            "indices": [i["name"] for i in coleccion.list_indexes()],
            "documento_ejemplo": ejemplo,
        }
    finally:
        cliente.close()
    ruta = carpeta / "consultas" / "mongo_resumen.json"
    ruta.write_text(json.dumps(datos, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    generados.append(ruta.name)


# Resumen y punto de entrada.

def _escribir_resumen(carpeta: Path, generados: list, errores: list, corrida: dict | None) -> None:
    # Escribe resumen.md con la corrida, los modelos, los formatos y la lista de archivos.
    lineas = [f"# Evidencias de ejecución — {datetime.now():%Y-%m-%d %H:%M:%S}", ""]
    if corrida:
        lineas += ["## Corrida", "", "| Indicador | Valor |", "|---|---|"]
        lineas += [f"| {k} | {v} |" for k, v in corrida.items() if k != "error"]
        lineas.append("")
    metricas = _leer(config.GOLD_DIR / "modelo" / "metricas.parquet")
    if metricas is not None:
        columnas = [c for c in ["modelo", "roc_auc", "pr_auc", "captura_top20"] if c in metricas]
        lineas += ["## Modelos", "", _tabla_md(metricas[columnas]), ""]
    formatos = _leer(config.GOLD_DIR / "comparacion_formatos.parquet")
    if formatos is not None:
        lineas += ["## CSV vs JSON vs Parquet", "", _tabla_md(formatos), ""]
    lineas += ["## Archivos generados", ""] + [f"- {g}" for g in generados]
    if errores:
        lineas += ["", "## Partes que no se pudieron generar", ""] + [f"- {e}" for e in errores]
    (carpeta / "resumen.md").write_text("\n".join(lineas) + "\n", encoding="utf-8")


def generar_evidencias(carpeta: Path | None = None, corrida: dict | None = None) -> Path:
    # Genera todas las evidencias y devuelve la carpeta donde quedaron.
    carpeta = carpeta or crear_carpeta_evidencias()
    generados: list[str] = []
    errores: list[str] = []
    run_id = corrida.get("run_id") if corrida else None

    for nombre, funcion in [("Gráficas de la capa oro", lambda: graficas_oro(carpeta, generados)),
                            ("Gráficas del modelo", lambda: graficas_modelo(carpeta, generados)),
                            ("PostgreSQL (consultas y control)",
                             lambda: evidencias_postgres(carpeta, generados, run_id)),
                            ("MongoDB", lambda: evidencias_mongo(carpeta, generados))]:
        try:
            funcion()
        except Exception as e:
            plt.close("all")
            errores.append(f"{nombre}: {e}")
            logging.getLogger("pipeline").warning(f"Evidencias – {nombre}: {e}\n{traceback.format_exc(limit=2)}")

    _escribir_resumen(carpeta, generados, errores, corrida)
    print(f"Evidencias: {len(generados)} archivos en {carpeta}")
    return carpeta


if __name__ == "__main__":
    generar_evidencias()
