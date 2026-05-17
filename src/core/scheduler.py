"""
core.scheduler — Planificador de Procesos (CPU Scheduler).

Implementa cuatro algoritmos clásicos de planificación de CPU:
    - FCFS     : First-Come, First-Served (no expulsivo)
    - SJF      : Shortest Job First (no expulsivo)
    - RR       : Round Robin (expulsivo, quantum configurable)
    - PRIORITY : Por prioridad (no expulsivo, prioridad 0 = más alta)

La cola de listos internamente usa collections.deque para O(1) en
operaciones append/popleft (relevante en RR).
"""

from __future__ import annotations

import threading
import time
from collections import deque
from enum import Enum, auto
from typing import Optional

from .process import PCB, ProcessState, ExitReason
from .resource import ResourcePool, InsufficientResourcesError


# ─────────────────────────────────────────────
# Enum de algoritmos
# ─────────────────────────────────────────────

class SchedulingAlgorithm(Enum):
    """Algoritmos de planificación soportados."""
    FCFS     = "FCFS"      # First-Come, First-Served
    SJF      = "SJF"       # Shortest Job First
    RR       = "RR"        # Round Robin
    PRIORITY = "PRIORITY"  # Por prioridad


# ─────────────────────────────────────────────
# Schedulerq
# ─────────────────────────────────────────────

class Scheduler:
    """
    Planificador de CPU con múltiples algoritmos intercambiables.

    El scheduler mantiene:
        - ready_queue  : Cola de procesos en estado READY (deque).
        - running      : Proceso actualmente en la CPU (o None).
        - all_processes: Diccionario pid → PCB de todos los procesos conocidos.
        - algorithm    : Algoritmo activo.
        - quantum      : Quantum para Round Robin (en ms).

    La ejecución es **simulada**: cuando se despacha un proceso, se crea
    un hilo daemon que "consume" el burst_time (sleeping real) y luego
    termina el proceso automáticamente.
    """

    DEFAULT_QUANTUM_MS: int = 4  # 4 ms por defecto

    def __init__(
        self,
        resource_pool: ResourcePool,
        algorithm: SchedulingAlgorithm = SchedulingAlgorithm.FCFS,
        quantum_ms: int = DEFAULT_QUANTUM_MS,
        on_event: Optional[callable] = None,
    ) -> None:
        self._lock = threading.RLock()
        self.resource_pool = resource_pool
        self.algorithm = algorithm
        self.quantum_ms = quantum_ms
        self._on_event = on_event or (lambda msg: None)

        self.ready_queue: deque[PCB] = deque()
        self.running: Optional[PCB] = None
        self.all_processes: dict[int, PCB] = {}

    # ------------------------------------------------------------------
    # Gestión de procesos
    # ------------------------------------------------------------------

    def add_process(self, pcb: PCB) -> None:
        """
        Agrega un nuevo proceso al scheduler.
        Transiciona NEW → READY y lo encola según el algoritmo.
        """
        with self._lock:
            pcb.transition(ProcessState.READY)
            self.all_processes[pcb.pid] = pcb
            self.ready_queue.append(pcb)
            self._on_event(
                f"[SCHEDULER] PID {pcb.pid} '{pcb.name}' → READY "
                f"(algoritmo={self.algorithm.value})"
            )
            # Intentar despachar si la CPU está libre
            self._try_dispatch()

    def terminate_process(
        self,
        pid: int,
        reason: ExitReason = ExitReason.USER_KILL,
    ) -> bool:
        """
        Termina forzosamente un proceso por PID.

        Returns:
            True si el proceso fue encontrado y terminado, False si no existe.
        """
        with self._lock:
            pcb = self.all_processes.get(pid)
            if pcb is None:
                return False

            if pcb.state == ProcessState.TERMINATED:
                return False  # Ya terminado

            # Quitar de la cola de listos si está ahí
            if pcb in self.ready_queue:
                try:
                    self.ready_queue.remove(pcb)
                except ValueError:
                    pass

            # Si está corriendo, lo marcamos para que el hilo lo detenga
            if pcb is self.running:
                self.running = None

            pcb.terminate(reason)

            # Liberar recursos si tenía asignados
            if self.resource_pool.has_allocation(pid):
                self.resource_pool.release(pid)

            self._on_event(
                f"[SCHEDULER] PID {pid} '{pcb.name}' → TERMINATED "
                f"(razón={reason.name})"
            )
            self._try_dispatch()
            return True

    # ------------------------------------------------------------------
    # Selección del siguiente proceso (política de scheduling)
    # ------------------------------------------------------------------

    def _select_next(self) -> Optional[PCB]:
        """
        Selecciona el siguiente proceso de ready_queue según el algoritmo.
        No extrae el proceso de la cola; eso lo hace _dispatch().
        """
        if not self.ready_queue:
            return None

        if self.algorithm == SchedulingAlgorithm.FCFS:
            return self.ready_queue[0]

        elif self.algorithm == SchedulingAlgorithm.SJF:
            return min(self.ready_queue, key=lambda p: p.remaining_time)

        elif self.algorithm == SchedulingAlgorithm.RR:
            return self.ready_queue[0]  # FIFO dentro del quantum

        elif self.algorithm == SchedulingAlgorithm.PRIORITY:
            # Menor valor numérico = mayor prioridad (estilo UNIX nice)
            return min(self.ready_queue, key=lambda p: p.priority)

        return self.ready_queue[0]

    # ------------------------------------------------------------------
    # Despacho
    # ------------------------------------------------------------------

    def _try_dispatch(self) -> None:
        """Intenta despachar un proceso si la CPU está libre."""
        if self.running is not None:
            return
        if not self.ready_queue:
            return

        next_pcb = self._select_next()
        if next_pcb is None:
            return

        self.ready_queue.remove(next_pcb)
        self._dispatch(next_pcb)

    def _dispatch(self, pcb: PCB) -> None:
        """
        Despacha un proceso: transiciona a RUNNING, solicita recursos y
        lanza un hilo daemon que simula la ejecución.
        """
        # Solicitar recursos (CPU + Memoria)
        try:
            self.resource_pool.request(
                pid=pcb.pid,
                cpu_cores=1,
                mem_mb=pcb.memory_mb,
            )
        except InsufficientResourcesError as exc:
            self._on_event(
                f"[SCHEDULER] PID {pcb.pid} no pudo ejecutarse: {exc}"
            )
            # Re-encolar al frente para reintento posterior
            self.ready_queue.appendleft(pcb)
            return

        pcb.transition(ProcessState.RUNNING)
        self.running = pcb
        self._on_event(
            f"[SCHEDULER] PID {pcb.pid} '{pcb.name}' → RUNNING "
            f"(burst={pcb.remaining_time}ms, mem={pcb.memory_mb}MB)"
        )

        # Calcular duración real de este quantum
        if self.algorithm == SchedulingAlgorithm.RR:
            slice_ms = min(self.quantum_ms, pcb.remaining_time)
        else:
            slice_ms = pcb.remaining_time

        t = threading.Thread(
            target=self._execute_slice,
            args=(pcb, slice_ms),
            daemon=True,
            name=f"cpu-pid-{pcb.pid}",
        )
        t.start()

    def _execute_slice(self, pcb: PCB, slice_ms: int) -> None:
        """
        Hilo que simula la ejecución de un proceso durante slice_ms.
        Al terminar, libera la CPU y re-encola (RR) o termina el proceso.
        """
        # Simulamos el tiempo de CPU (escala 1ms → 0.01s para no bloquear la demo)
        time.sleep(slice_ms * 0.01)

        with self._lock:
            # Si el proceso ya fue terminado externamente, no hacer nada
            if pcb.state == ProcessState.TERMINATED:
                if self.resource_pool.has_allocation(pcb.pid):
                    self.resource_pool.release(pcb.pid)
                self.running = None
                self._try_dispatch()
                return

            pcb.remaining_time -= slice_ms

            if self.algorithm == SchedulingAlgorithm.RR and pcb.remaining_time > 0:
                # No terminó: volver a la cola (preemption)
                self.resource_pool.release(pcb.pid)
                pcb.transition(ProcessState.READY)
                self.running = None
                self.ready_queue.append(pcb)
                self._on_event(
                    f"[SCHEDULER] PID {pcb.pid} '{pcb.name}' preemptado → READY "
                    f"(restante={pcb.remaining_time}ms)"
                )
            else:
                # Proceso completó su ráfaga
                self.resource_pool.release(pcb.pid)
                self.running = None
                if pcb.state != ProcessState.TERMINATED:
                    pcb.transition(ProcessState.TERMINATED)
                    pcb.exit_reason = ExitReason.NORMAL
                self._on_event(
                    f"[SCHEDULER] PID {pcb.pid} '{pcb.name}' → TERMINATED "
                    f"(razón=NORMAL)"
                )

            self._try_dispatch()

    # ------------------------------------------------------------------
    # Consultas
    # ------------------------------------------------------------------

    def get_all(self) -> list[PCB]:
        """Retorna todos los procesos conocidos (cualquier estado)."""
        with self._lock:
            return list(self.all_processes.values())

    def get_active(self) -> list[PCB]:
        """Retorna procesos que NO están en TERMINATED."""
        with self._lock:
            return [
                p for p in self.all_processes.values()
                if p.state != ProcessState.TERMINATED
            ]

    def change_algorithm(self, algorithm: SchedulingAlgorithm) -> None:
        """Cambia el algoritmo de planificación en caliente."""
        with self._lock:
            self.algorithm = algorithm
            self._on_event(
                f"[SCHEDULER] Algoritmo cambiado a {algorithm.value}"
            )

    def __repr__(self) -> str:
        with self._lock:
            return (
                f"Scheduler(algorithm={self.algorithm.value}, "
                f"quantum={self.quantum_ms}ms, "
                f"ready={len(self.ready_queue)}, "
                f"running={'PID-' + str(self.running.pid) if self.running else 'None'})"
            )
