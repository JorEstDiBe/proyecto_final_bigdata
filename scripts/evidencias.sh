#!/usr/bin/env bash
# Guarda las evidencias que no salen solas del flujo en Mac, Linux o Git Bash.
# Se corre desde la carpeta del proyecto con los contenedores arriba.
carpeta="evidencias/manual_$(date +%Y%m%d_%H%M%S)"
mkdir -p "$carpeta"

docker compose ps                                    > "$carpeta/docker_compose_ps.txt"
docker compose exec -T pipeline pytest -v            > "$carpeta/pytest.txt" 2>&1
docker compose exec -T pipeline python -m pipeline.fase6_despliegue.evidencias > "$carpeta/generar_evidencias.txt" 2>&1
docker compose logs --no-color --tail 500 pipeline   > "$carpeta/logs_pipeline.txt"
docker exec docker_mongo mongosh chicago --quiet --eval "db.inspecciones_raw.countDocuments()" > "$carpeta/mongo_count.txt"

echo "Listo. Revise $carpeta y la carpeta evidencias/ más reciente (gráficas, tablas, resumen.md)."
