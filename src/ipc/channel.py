"""
ipc.channel — Canal de Comunicación entre Procesos.

Implementa un canal de mensajes basado en queue.Queue para
comunicación asíncrona y thread-safe entre procesos simulados.

Características:
    - Capacidad máxima configurable (buffer acotado).
    - Métodos send() y receive() bloqueantes o no bloqueantes.
    - Soporte para múltiples productores y consumidores.
    - Registro de mensajes con timestamps.
"""

from __future__ import annotations

import queue
import time
from dataclasses import dataclass, field
from typing import Any, Optional


# ─────────────────────────────────────────────
# Mensaje
# ─────────────────────────────────────────────

@dataclass
class Message:
    """Mensaje intercambiado a través del canal."""
    sender_pid: int
    receiver_pid: Optional[int]  # None = broadcast
    content: Any
    timestamp: float = field(default_factory=time.time)
    message_type: str = "DATA"  # "DATA", "SIGNAL", "CONTROL"

    def __repr__(self) -> str:
        ts = time.strftime("%H:%M:%S", time.localtime(self.timestamp))
        return (
            f"Message(from={self.sender_pid}, to={self.receiver_pid or 'ALL'}, "
            f"type={self.message_type}, ts={ts}, content={self.content!r})"
        )


# ─────────────────────────────────────────────
# Canal de mensajes
# ─────────────────────────────────────────────

class MessageChannel:
    """
    Canal de comunicación FIFO basado en queue.Queue.

    Args:
        name    : Nombre descriptivo del canal.
        maxsize : Capacidad máxima del buffer (0 = ilimitada).

    Uso típico:
        canal = MessageChannel("canal-principal", maxsize=10)
        canal.send(msg)
        msg = canal.receive(timeout=1.0)
    """

    def __init__(self, name: str = "default", maxsize: int = 0) -> None:
        self.name = name
        self._queue: queue.Queue[Message] = queue.Queue(maxsize=maxsize)
        self._sent_count: int = 0
        self._received_count: int = 0

    def send(
        self,
        message: Message,
        block: bool = True,
        timeout: Optional[float] = None,
    ) -> bool:
        """
        Envía un mensaje al canal.

        Args:
            message : Mensaje a enviar.
            block   : Si True, bloquea si el buffer está lleno.
            timeout : Tiempo máximo de espera en segundos.

        Returns:
            True si el mensaje fue encolado, False si el canal está lleno
            y block=False (o se agotó el timeout).
        """
        try:
            self._queue.put(message, block=block, timeout=timeout)
            self._sent_count += 1
            return True
        except queue.Full:
            return False

    def receive(
        self,
        block: bool = True,
        timeout: Optional[float] = None,
    ) -> Optional[Message]:
        """
        Recibe un mensaje del canal.

        Args:
            block   : Si True, bloquea si el canal está vacío.
            timeout : Tiempo máximo de espera en segundos.

        Returns:
            El siguiente Message, o None si el canal está vacío y
            block=False (o se agotó el timeout).
        """
        try:
            msg = self._queue.get(block=block, timeout=timeout)
            self._received_count += 1
            return msg
        except queue.Empty:
            return None

    def task_done(self) -> None:
        """Marca el último mensaje recibido como procesado (para join())."""
        self._queue.task_done()

    def join(self) -> None:
        """Bloquea hasta que todos los mensajes hayan sido procesados."""
        self._queue.join()

    @property
    def size(self) -> int:
        """Número de mensajes actualmente en el canal."""
        return self._queue.qsize()

    @property
    def is_empty(self) -> bool:
        return self._queue.empty()

    @property
    def is_full(self) -> bool:
        return self._queue.full()

    @property
    def stats(self) -> dict:
        return {
            "channel": self.name,
            "sent": self._sent_count,
            "received": self._received_count,
            "pending": self.size,
        }

    def __repr__(self) -> str:
        return (
            f"MessageChannel(name='{self.name}', "
            f"size={self.size}, sent={self._sent_count}, "
            f"received={self._received_count})"
        )
