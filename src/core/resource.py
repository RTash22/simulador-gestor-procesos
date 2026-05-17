"""
core.resource — Pool de Recursos del Sistema.

Modela la disponibilidad de CPU y Memoria del sistema.
Implementa request() y release() thread-safe con detección de
insuficiencia de recursos.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Optional


# ─────────────────────────────────────────────
# Excepción de recursos
# ─────────────────────────────────────────────

class InsufficientResourcesError(Exception):
    """Se lanza cuando no hay suficientes recursos para satisfacer una petición."""

    def __init__(self, resource: str, requested: int, available: int) -> None:
        super().__init__(
            f"Recursos insuficientes: se solicitaron {requested} de '{resource}' "
            f"pero solo hay {available} disponibles."
        )
        self.resource = resource
        self.requested = requested
        self.available = available


# ─────────────────────────────────────────────
# Pool de Recursos
# ─────────────────────────────────────────────

@dataclass
class ResourceSnapshot:
    """Instantánea inmutable del estado de recursos (para display)."""
    cpu_total: int
    cpu_used: int
    mem_total_mb: int
    mem_used_mb: int

    @property
    def cpu_free(self) -> int:
        return self.cpu_total - self.cpu_used

    @property
    def mem_free_mb(self) -> int:
        return self.mem_total_mb - self.mem_used_mb

    @property
    def cpu_pct(self) -> float:
        return (self.cpu_used / self.cpu_total) * 100 if self.cpu_total else 0.0

    @property
    def mem_pct(self) -> float:
        return (self.mem_used_mb / self.mem_total_mb) * 100 if self.mem_total_mb else 0.0


class ResourcePool:
    """
    Pool de recursos del sistema (CPU + Memoria).

    Configuración por defecto:
        - 1 núcleo de CPU
        - 4096 MB de RAM

    Todos los accesos a contadores son protegidos con threading.Lock
    para garantizar consistencia en entornos multihilo.
    """

    DEFAULT_CPU_CORES: int = 1
    DEFAULT_MEM_MB: int = 4096

    def __init__(
        self,
        cpu_cores: int = DEFAULT_CPU_CORES,
        mem_mb: int = DEFAULT_MEM_MB,
    ) -> None:
        self._lock = threading.Lock()

        self._cpu_total: int = cpu_cores
        self._cpu_used: int = 0

        self._mem_total_mb: int = mem_mb
        self._mem_used_mb: int = 0

        # Registro de procesos que tienen recursos asignados: pid → (cpu, mem)
        self._allocations: dict[int, tuple[int, int]] = {}

    # ------------------------------------------------------------------
    # Solicitar recursos
    # ------------------------------------------------------------------

    def request(
        self,
        pid: int,
        cpu_cores: int = 1,
        mem_mb: int = 256,
    ) -> None:
        """
        Solicita recursos para un proceso.

        Args:
            pid       : PID del proceso solicitante.
            cpu_cores : Núcleos de CPU solicitados (default: 1).
            mem_mb    : Memoria RAM en MB solicitada (default: 256 MB).

        Raises:
            InsufficientResourcesError: Si no hay suficiente CPU o Memoria.
            ValueError: Si el proceso ya tiene recursos asignados.
        """
        with self._lock:
            if pid in self._allocations:
                raise ValueError(
                    f"El proceso PID {pid} ya tiene recursos asignados. "
                    "Llame a release() primero."
                )

            # Verificar CPU
            cpu_free = self._cpu_total - self._cpu_used
            if cpu_cores > cpu_free:
                raise InsufficientResourcesError("CPU", cpu_cores, cpu_free)

            # Verificar Memoria
            mem_free = self._mem_total_mb - self._mem_used_mb
            if mem_mb > mem_free:
                raise InsufficientResourcesError("Memoria", mem_mb, mem_free)

            # Asignar
            self._cpu_used += cpu_cores
            self._mem_used_mb += mem_mb
            self._allocations[pid] = (cpu_cores, mem_mb)

    # ------------------------------------------------------------------
    # Liberar recursos
    # ------------------------------------------------------------------

    def release(self, pid: int) -> None:
        """
        Libera los recursos asignados a un proceso.

        Args:
            pid: PID del proceso cuya asignación se va a liberar.

        Raises:
            KeyError: Si el PID no tiene recursos asignados.
        """
        with self._lock:
            if pid not in self._allocations:
                raise KeyError(
                    f"No hay recursos asignados al proceso PID {pid}."
                )

            cpu_cores, mem_mb = self._allocations.pop(pid)
            self._cpu_used -= cpu_cores
            self._mem_used_mb -= mem_mb

    # ------------------------------------------------------------------
    # Consultas de estado (read-only)
    # ------------------------------------------------------------------

    def snapshot(self) -> ResourceSnapshot:
        """Retorna una instantánea inmutable del estado actual."""
        with self._lock:
            return ResourceSnapshot(
                cpu_total=self._cpu_total,
                cpu_used=self._cpu_used,
                mem_total_mb=self._mem_total_mb,
                mem_used_mb=self._mem_used_mb,
            )

    def has_allocation(self, pid: int) -> bool:
        """Indica si el proceso PID tiene recursos asignados actualmente."""
        with self._lock:
            return pid in self._allocations

    def get_allocation(self, pid: int) -> Optional[tuple[int, int]]:
        """Retorna la tupla (cpu_cores, mem_mb) asignada a un PID, o None."""
        with self._lock:
            return self._allocations.get(pid)

    def __repr__(self) -> str:
        snap = self.snapshot()
        return (
            f"ResourcePool(CPU={snap.cpu_used}/{snap.cpu_total} núcleos, "
            f"RAM={snap.mem_used_mb}/{snap.mem_total_mb} MB)"
        )
