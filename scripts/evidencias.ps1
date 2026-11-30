# Guarda las evidencias que no salen solas del flujo en Windows PowerShell.
# Se corre desde la carpeta del proyecto con los contenedores arriba.
$ErrorActionPreference = "Continue"
$fecha = Get-Date -Format "yyyyMMdd_HHmmss"
$carpeta = "evidencias\manual_$fecha"
New-Item -ItemType Directory -Force -Path $carpeta | Out-Null

docker compose ps                                   | Out-File -Encoding utf8 "$carpeta\docker_compose_ps.txt"
docker compose exec -T pipeline pytest -v           | Out-File -Encoding utf8 "$carpeta\pytest.txt"
docker compose exec -T pipeline python -m pipeline.fase6_despliegue.evidencias | Out-File -Encoding utf8 "$carpeta\generar_evidencias.txt"
docker compose logs --no-color --tail 500 pipeline  | Out-File -Encoding utf8 "$carpeta\logs_pipeline.txt"
docker exec docker_mongo mongosh chicago --quiet --eval "db.inspecciones_raw.countDocuments()" | Out-File -Encoding utf8 "$carpeta\mongo_count.txt"

Write-Host "Listo. Revise $carpeta y la carpeta evidencias\ más reciente (gráficas, tablas, resumen.md)."
