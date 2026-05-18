 """
core.process — Bloque de Control de Proceso (PCB).

Define:
    ProcessState       : Enum de estados del ciclo de vida de un proceso.
    ExitReason         : Enum de causas de terminación.
    InvalidTransitionError : Excepción para transiciones de estado ilegales.
    PCB                : Clase que modela el Bloque de Control de Proceso.
"""

from __future__ import annotations

import threading
import time
from enum import Enum, auto
from typing import Optional


# ─────────────────────────────────────────────
# Enumeradores
# ─────────────────────────────────────────────

class ProcessState(Enum):
    """Estados del ciclo de vida de un proceso (ISO/IEC 9945)."""
    NEW        = auto()   # Proceso recién creado, aún no en la cola de listos
    READY      = auto()   # En cola de listos, esperando CPU
    RUNNING    = auto()   # Ejecutándose en la CPU
    WAITING    = auto()   # Bloqueado esperando un recurso o evento de I/O
    TERMINATED = auto()   # Ha finalizado su ejecución


class ExitReason(Enum):
    """Causas de terminación de un proceso."""
    NORMAL    = auto()   # Finalizó correctamente (exit code 0)
    ERROR     = auto()   # Terminó con un error en tiempo de ejecución
    DEADLOCK  = auto()   # Víctima de resolución de interbloqueo
    USER_KILL = auto()   # Terminado manualmente por el usuario/OS


# ─────────────────────────────────────────────
# Tabla de transiciones válidas
# ─────────────────────────────────────────────

# Mapa: estado_actual → {estados_destino_válidos}
_VALID_TRANSITIONS: dict[ProcessState, set[ProcessState]] = {
    ProcessState.NEW:        {ProcessState.READY},
    ProcessState.READY:      {ProcessState.RUNNING, ProcessState.TERMINATED},
    ProcessState.RUNNING:    {ProcessState.READY, ProcessState.WAITING, ProcessState.TERMINATED},
    ProcessState.WAITING:    {ProcessState.READY, ProcessState.TERMINATED},
    ProcessState.TERMINATED: set(),  # Estado absorbente
}


# ─────────────────────────────────────────────
# Excepción personalizada
# ─────────────────────────────────────────────

class InvalidTransitionError(Exception):
    """Se levanta cuando se intenta una transición de estado ilegal."""

    def __init__(self, current: ProcessState, target: ProcessState) -> None:
        super().__init__(
            f"Transición inválida: {current.name} → {target.name}"
        )
        self.current = current
        self.target = target


# ─────────────────────────────────────────────
# Generador de PID thread-safe (Singleton)
# ─────────────────────────────────────────────

class _PIDCounter:
    """Contador autoincremental de PIDs protegido con threading.Lock."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counter: int = 0

    def next(self) -> int:
        with self._lock:
            self._counter += 1
            return self._counter

    def reset(self) -> None:
        """Reinicia el contador (útil para pruebas unitarias)."""
        with self._lock:
            self._counter = 0


_pid_counter = _PIDCounter()


# ─────────────────────────────────────────────
# Clase PCB
# ─────────────────────────────────────────────

class PCB:
    """
    Process Control Block (Bloque de Control de Proceso).

    Almacena toda la información de estado que el sistema operativo
    necesita para gestionar un proceso.

    Atributos:
        pid           : Identificador único del proceso.
        name          : Nombre descriptivo (ej. "calc", "editor").
        state         : Estado actual (ProcessState).
        priority      : Prioridad (0 = mayor prioridad, 99 = menor).
        burst_time    : Tiempo de ráfaga de CPU estimado en ms.
        remaining_time: Tiempo de ráfaga restante (usado por RR/SJF).
        memory_mb     : Memoria solicitada en megabytes.
        created_at    : Timestamp UNIX de creación.
        started_at    : Timestamp UNIX de primera ejecución (None si no ha corrido).
        finished_at   : Timestamp UNIX de finalización (None si activo).
        exit_reason   : Razón de terminación (None si activo).
        history       : Lista de tuplas (timestamp, estado_anterior, estado_nuevo).
    """

    def __init__(
        self,
        name: str,
        burst_time: int = 10,
        priority: int = 50,
        memory_mb: int = 256,
    ) -> None:
        self.pid: int = _pid_counter.next()
        self.name: str = name
        self.state: ProcessState = ProcessState.NEW
        self.priority: int = max(0, min(99, priority))
        self.burst_time: int = burst_time          # ms totales
        self.remaining_time: int = burst_time      # ms restantes
        self.memory_mb: int = memory_mb

        self.created_at: float = time.time()
        self.started_at: Optional[float] = None
        self.finished_at: Optional[float] = None
        self.exit_reason: Optional[ExitReason] = None

        # Historial de transiciones: (timestamp, from_state, to_state)
        self.history: list[tuple[float, ProcessState, ProcessState]] = []

        # Puntero al contexto del hilo de ejecución (simulado)
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # Transición de estado
    # ------------------------------------------------------------------

    def transition(self, target: ProcessState) -> None:
        """
        Realiza una transición de estado validada.

        Args:
            target: Estado destino deseado.

        Raises:
            InvalidTransitionError: Si la transición es ilegal.
        """
        with self._lock:
            allowed = _VALID_TRANSITIONS.get(self.state, set())
            if target not in allowed:
                raise InvalidTransitionError(self.state, target)

            previous = self.state
            self.state = target
            now = time.time()
            self.history.append((now, previous, target))

            # Marcadores de tiempo
            if target == ProcessState.RUNNING and self.started_at is None:
                self.started_at = now
            elif target == ProcessState.TERMINATED:
                self.finished_at = now

    # ------------------------------------------------------------------
    # Utilidades
    # ------------------------------------------------------------------

    def terminate(self, reason: ExitReason = ExitReason.NORMAL) -> None:
        """
        Atajo para terminar el proceso desde cualquier estado válido.
        Intenta ir directamente a TERMINATED; si la transición directa
        no es válida (ej. desde NEW), primero va a READY.
        """
        with self._lock:
            current = self.state

        if current == ProcessState.NEW:
            # NEW → READY → TERMINATED
            self.transition(ProcessState.READY)

        self.transition(ProcessState.TERMINATED)
        with self._lock:
            self.exit_reason = reason

    @property
    def turnaround_time(self) -> Optional[float]:
        """Tiempo de retorno = finished_at - created_at (None si no terminó)."""
        if self.finished_at is None:
            return None
        return self.finished_at - self.created_at

    @property
    def waiting_time(self) -> Optional[float]:
        """Tiempo de espera = turnaround_time - burst_time (ms → s)."""
        if self.turnaround_time is None or self.started_at is None:
            return None
        return self.turnaround_time - (self.burst_time / 1000)

    def __repr__(self) -> str:
        return (
            f"PCB(pid={self.pid}, name='{self.name}', "
            f"state={self.state.name}, priority={self.priority}, "
            f"burst={self.burst_time}ms, mem={self.memory_mb}MB)"
        )
