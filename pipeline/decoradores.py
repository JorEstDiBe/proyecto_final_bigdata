"""
Decoradores propios para las tareas de Prefect (Taller 3).

- timing_decorator: mide y registra la duración de cada tarea.
- reporte_tamano: reporta el tamaño en disco de la carpeta de una capa.

Recordatorio de la Sesión 3: al combinar decoradores, @task siempre va
ARRIBA, para que Prefect controle el estado de toda la función decorada.
"""
import logging
import os
import time
from functools import wraps
from typing import Callable

from prefect import get_run_logger

# Aquí se acumulan los tiempos de cada tarea de la corrida actual.
# El flujo los guarda al final en la tabla control.tiempos_tareas (observabilidad).
TIEMPOS_TAREAS: list[dict] = []


def obtener_logger():
    """Logger de Prefect si estamos dentro de un flujo; si no, uno normal."""
    try:
        return get_run_logger()
    except Exception:
        return logging.getLogger("pipeline")


def timing_decorator(func: Callable) -> Callable:
    """Decorador para medir el tiempo de ejecución de una tarea."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger = obtener_logger()
        inicio = time.time()

        resultado = func(*args, **kwargs)

        duracion = time.time() - inicio
        TIEMPOS_TAREAS.append({"tarea": func.__name__, "segundos": round(duracion, 2)})
        logger.info(f"Tarea '{func.__name__}' completada en {duracion:.2f} segundos")
        return resultado

    return wrapper


def get_directory_size(path=".") -> int:
    """Tamaño total en bytes de una carpeta (función entregada en el Taller 3)."""
    total_size = 0
    for dirpath, dirnames, filenames in os.walk(path):
        for f in filenames:
            fp = os.path.join(dirpath, f)
            if not os.path.islink(fp):
                total_size += os.path.getsize(fp)
    return total_size


def tamano_legible(num_bytes: float) -> str:
    """Convierte bytes a una unidad legible (KB, MB, GB)."""
    for unidad in ["B", "KB", "MB", "GB"]:
        if num_bytes < 1024:
            return f"{num_bytes:.2f} {unidad}"
        num_bytes /= 1024
    return f"{num_bytes:.2f} TB"


def reporte_tamano(carpeta) -> Callable:
    """Decorador con parámetro: reporta el tamaño de 'carpeta' después de la tarea."""
    def decorador(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            resultado = func(*args, **kwargs)
            tamano = get_directory_size(carpeta)
            obtener_logger().info(f"Tamaño de {carpeta}: {tamano_legible(tamano)}")
            return resultado
        return wrapper
    return decorador