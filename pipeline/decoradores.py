# Decoradores propios para las tareas de Prefect.
# El decorador task de Prefect siempre va arriba de estos para que Prefect controle toda la función.
import logging
import os
import time
from functools import wraps
from typing import Callable

from prefect import get_run_logger

# Aquí se guardan los tiempos de cada tarea de la corrida actual.
TIEMPOS_TAREAS: list[dict] = []


def obtener_logger():
    # Usa el logger de Prefect dentro de un flujo y uno normal por fuera.
    try:
        return get_run_logger()
    except Exception:
        return logging.getLogger("pipeline")


def timing_decorator(func: Callable) -> Callable:
    # Mide cuánto tarda una tarea y lo registra.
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
    # Suma el tamaño en bytes de todos los archivos de una carpeta.
    total_size = 0
    for dirpath, dirnames, filenames in os.walk(path):
        for f in filenames:
            fp = os.path.join(dirpath, f)
            if not os.path.islink(fp):
                total_size += os.path.getsize(fp)
    return total_size


def tamano_legible(num_bytes: float) -> str:
    # Convierte bytes a KB, MB o GB.
    for unidad in ["B", "KB", "MB", "GB"]:
        if num_bytes < 1024:
            return f"{num_bytes:.2f} {unidad}"
        num_bytes /= 1024
    return f"{num_bytes:.2f} TB"


def reporte_tamano(carpeta) -> Callable:
    # Reporta el tamaño de una carpeta cuando termina la tarea.
    def decorador(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            resultado = func(*args, **kwargs)
            tamano = get_directory_size(carpeta)
            obtener_logger().info(f"Tamaño de {carpeta}: {tamano_legible(tamano)}")
            return resultado
        return wrapper
    return decorador
