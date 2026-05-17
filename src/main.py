"""
main.py — Punto de entrada del Simulador de Gestor de Procesos.

Ejecutar con:
    python src/main.py

Flujo de inicialización:
    1. Crear el logger de eventos.
    2. Crear el pool de recursos (1 CPU, 4096 MB RAM).
    3. Crear el planificador (FCFS por defecto).
    4. Instanciar y arrancar la CLI.
"""

from __future__ import annotations

import sys
import os

# ─── Ajustar el PYTHONPATH para importaciones relativas ───────────────
# Permite ejecutar `python src/main.py` desde la raíz del proyecto
# garantizando que los paquetes core/, ipc/ y ui/ sean encontrados.
_SRC_DIR = os.path.dirname(os.path.abspath(__file__))
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

# ─── Imports del proyecto ─────────────────────────────────────────────
from core.resource import ResourcePool
from core.scheduler import Scheduler, SchedulingAlgorithm
from ui.logger import EventLogger
from ui.cli import CLI


def main() -> None:
    """Punto de entrada principal."""

    # 1. Logger — registra todos los eventos del simulador
    logger = EventLogger(
        max_entries=1000,
        show_thread=False,
    )

    # Conectar el logger al scheduler mediante callback
    def log_event(msg: str) -> None:
        logger.info(msg)

    # 2. Pool de recursos del sistema
    #    Configuración: 1 núcleo de CPU, 4096 MB de RAM
    resource_pool = ResourcePool(cpu_cores=1, mem_mb=4096)

    # 3. Planificador de CPU
    #    Algoritmo inicial: FCFS | Quantum RR: 4 ms
    scheduler = Scheduler(
        resource_pool=resource_pool,
        algorithm=SchedulingAlgorithm.FCFS,
        quantum_ms=4,
        on_event=log_event,
    )

    # 4. Interfaz de usuario CLI
    cli = CLI(
        scheduler=scheduler,
        resource_pool=resource_pool,
        logger=logger,
    )

    try:
        cli.run()
    except KeyboardInterrupt:
        print("\n\n  Interrupción por teclado. Saliendo...\n")
        logger.close()
        sys.exit(0)


if __name__ == "__main__":
    main()
