"""
ui — Interfaz de usuario del simulador.

Submódulos:
    cli    : Menú interactivo por consola
    logger : Logger de eventos thread-safe con timestamps
"""
from .logger import EventLogger
from .cli import CLI

__all__ = ["EventLogger", "CLI"]
