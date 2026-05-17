"""
ui.logger — Logger de Eventos Thread-Safe.

Registra cada evento del simulador con un timestamp de precisión
microsegundo. Usa threading.Lock para garantizar que las escrituras
sean atómicas y no se entrelacen en entornos multihilo.

Características:
    - Buffer en memoria con límite configurable.
    - Escritura opcional a fichero de log.
    - Niveles de severidad: INFO, WARNING, ERROR.
    - Callback para integración con UI en tiempo real.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from enum import Enum, auto
from pathlib import Path
from typing import Callable, Optional


# ─────────────────────────────────────────────
# Nivel de log
# ─────────────────────────────────────────────

class LogLevel(Enum):
    INFO    = "INFO "
    WARNING = "WARN "
    ERROR   = "ERROR"


# ─────────────────────────────────────────────
# Entrada de log
# ─────────────────────────────────────────────

class LogEntry:
    """Una entrada individual en el registro de eventos."""

    __slots__ = ("timestamp", "level", "message", "thread_name")

    def __init__(self, level: LogLevel, message: str) -> None:
        self.timestamp: float = time.time()
        self.level: LogLevel = level
        self.message: str = message
        self.thread_name: str = threading.current_thread().name

    def formatted(self, show_thread: bool = False) -> str:
        ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.timestamp))
        micro = f"{int((self.timestamp % 1) * 1_000_000):06d}"
        base = f"[{ts}.{micro}] [{self.level.value}] {self.message}"
        if show_thread:
            base += f"  (hilo: {self.thread_name})"
        return base

    def __repr__(self) -> str:
        return self.formatted()


# ─────────────────────────────────────────────
# Logger principal
# ─────────────────────────────────────────────

class EventLogger:
    """
    Logger de eventos thread-safe para el simulador.

    Args:
        max_entries  : Máximo de entradas en el buffer en memoria.
        log_file     : Ruta del archivo de log (None = sin archivo).
        show_thread  : Si True, incluye el nombre del hilo en el formato.
        on_new_entry : Callback invocado tras cada nueva entrada.
    """

    def __init__(
        self,
        max_entries: int = 500,
        log_file: Optional[Path] = None,
        show_thread: bool = False,
        on_new_entry: Optional[Callable[[LogEntry], None]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._buffer: deque[LogEntry] = deque(maxlen=max_entries)
        self._log_file = log_file
        self._show_thread = show_thread
        self._on_new_entry = on_new_entry

        # Abrir archivo de log si se especificó
        self._file_handle = None
        if log_file is not None:
            log_file.parent.mkdir(parents=True, exist_ok=True)
            self._file_handle = open(log_file, "a", encoding="utf-8", buffering=1)

    # ------------------------------------------------------------------
    # Métodos de registro
    # ------------------------------------------------------------------

    def info(self, message: str) -> None:
        """Registra un evento informativo."""
        self._log(LogLevel.INFO, message)

    def warning(self, message: str) -> None:
        """Registra una advertencia."""
        self._log(LogLevel.WARNING, message)

    def error(self, message: str) -> None:
        """Registra un error."""
        self._log(LogLevel.ERROR, message)

    def _log(self, level: LogLevel, message: str) -> None:
        """Método interno thread-safe para registrar una entrada."""
        entry = LogEntry(level, message)

        with self._lock:
            self._buffer.append(entry)

            if self._file_handle is not None:
                try:
                    self._file_handle.write(
                        entry.formatted(self._show_thread) + "\n"
                    )
                except OSError:
                    pass  # No interrumpir la simulación por errores de I/O

        # Callback fuera del lock para evitar deadlocks si el callback loguea
        if self._on_new_entry is not None:
            try:
                self._on_new_entry(entry)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # Consultas
    # ------------------------------------------------------------------

    def get_entries(
        self,
        last_n: Optional[int] = None,
        level: Optional[LogLevel] = None,
    ) -> list[LogEntry]:
        """
        Retorna entradas del buffer.

        Args:
            last_n : Si se especifica, retorna sólo las últimas N entradas.
            level  : Si se especifica, filtra por nivel de severidad.
        """
        with self._lock:
            entries = list(self._buffer)

        if level is not None:
            entries = [e for e in entries if e.level == level]

        if last_n is not None:
            entries = entries[-last_n:]

        return entries

    def format_all(self, last_n: Optional[int] = None) -> str:
        """Retorna todas las entradas formateadas como string multilínea."""
        return "\n".join(
            e.formatted(self._show_thread)
            for e in self.get_entries(last_n=last_n)
        )

    def clear(self) -> None:
        """Vacía el buffer en memoria (no borra el archivo de log)."""
        with self._lock:
            self._buffer.clear()

    @property
    def count(self) -> int:
        """Número de entradas actualmente en el buffer."""
        with self._lock:
            return len(self._buffer)

    # ------------------------------------------------------------------
    # Context manager
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Cierra el archivo de log si está abierto."""
        with self._lock:
            if self._file_handle is not None:
                self._file_handle.flush()
                self._file_handle.close()
                self._file_handle = None

    def __enter__(self) -> "EventLogger":
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"EventLogger(entries={self.count}, file={self._log_file})"
