# Evidencias de ejecución — 2026-11-30 02:40:49

## Corrida

| Indicador | Valor |
|---|---|
| run_id | 249cf566-25ad-427b-ac85-e7db65be5dc8 |
| modo | completa |
| estado | COMPLETED |
| inicio | 2026-11-30 02:35:38.335771 |
| registros_extraidos | 319105 |
| documentos_mongo | 319105 |
| inspecciones_plata | 319105 |
| violaciones_plata | 1032368 |
| fin | 2026-11-30 02:40:45.936537 |
| duracion_seg | 307.6 |
| mb_bronce | 429.7 |
| mb_plata | 98.34 |
| mb_oro | 7.08 |

## Modelos

| modelo | roc_auc | pr_auc | captura_top20 |
|---|---|---|---|
| Regla actual (nivel de riesgo) | 0.4976 | 0.2107 | 0.2017 |
| Regresión logística | 0.6557 | 0.322 | 0.3251 |
| Random Forest | 0.6748 | 0.341 | 0.3357 |
| Gradient Boosting | 0.6789 | 0.3456 | 0.3425 |

## CSV vs JSON vs Parquet

| formato | mb | segundos_consulta |
|---|---|---|
| CSV | 72.27 | 0.606 |
| JSON | 176.74 | 0.781 |
| Parquet | 11.64 | 0.052 |

## Archivos generados

- 01_tasa_falla_mensual.png
- tasa_falla_mensual.csv
- tasa_falla_por_categoria.csv
- 02a_tasa_falla_tipo_de_establecimiento.png
- 02b_tasa_falla_nivel_de_riesgo.png
- 02c_tasa_falla_tipo_de_inspección.png
- tasa_falla_por_area_comunitaria.csv
- 03_tasa_falla_area_comunitaria.png
- 04_resultados_inspecciones.png
- 05_top_violaciones.png
- top_30_violaciones.csv
- 06_comparacion_formatos.png
- comparacion_formatos.csv
- metricas_modelos.csv
- 07_metricas_modelos.png
- 08_curva_captura.png
- 09_curva_roc.png
- 10_importancia_variables.png
- importancia_variables.csv
- ranking_prioridad_top100.csv
- 11_mapa_riesgo.png
- consultas_postgres.txt
- historial_corridas.csv
- tiempos_tareas.csv
- 12_tiempos_tareas.png
- calidad_datos.csv
- 13_tamano_capas.png
- mongo_resumen.json
