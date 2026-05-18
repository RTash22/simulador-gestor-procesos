"""
ipc.semaphore — Problema Clásico Productor-Consumidor.

Implementación con sincronización usando:
    - threading.Semaphore : Para controlar slots vacíos y llenos (señalización).
    - threading.Condition : Para espera condicional avanzada.
    - threading.Thread    : Hilos de productor(es) y consumidor(es).

El buffer acotado tiene capacidad BUFFER_SIZE.
El productor genera ítems durante N_ITEMS iteraciones.
El consumidor los procesa hasta que recibe la señal de fin (SENTINEL).

Este patrón demuestra:
    1. Exclusión mutua en el acceso al buffer compartido.
    2. Coordinación productor-consumidor sin busy-waiting.
    3. Paso de mensajes estructurado con el canal MessageChannel.
"""

from __future__ import annotations

import threading
import time
import random
from typing import Callable, Optional

from .channel import MessageChannel, Message


# ─────────────────────────────────────────────
# Sentinel para señalizar fin de producción
# ─────────────────────────────────────────────

_SENTINEL = object()


# ─────────────────────────────────────────────
# Productor-Consumidor
# ─────────────────────────────────────────────

class ProducerConsumerDemo:
    """
    Demostración del problema Productor-Consumidor usando semáforos.

    Parámetros:
        buffer_size  : Capacidad máxima del buffer compartido.
        n_producers  : Número de hilos productores.
        n_consumers  : Número de hilos consumidores.
        n_items      : Total de ítems a producir por cada productor.
        on_event     : Callback(str) para notificar eventos al logger.
        delay_ms     : Retardo máximo aleatorio en ms entre operaciones.
    """

    def __init__(
        self,
        buffer_size: int = 5,
        n_producers: int = 1,
        n_consumers: int = 1,
        n_items: int = 8,
        on_event: Optional[Callable[[str], None]] = None,
        delay_ms: int = 300,
    ) -> None:
        self.buffer_size = buffer_size
        self.n_producers = n_producers
        self.n_consumers = n_consumers
        self.n_items = n_items
        self._on_event = on_event or print
        self.delay_ms = delay_ms

        # Canal compartido (buffer acotado)
        self._channel = MessageChannel(name="prod-cons", maxsize=buffer_size)

        # ─── Semáforos ───────────────────────────────────────────────
        # empty: cuenta cuántos slots vacíos hay → productor hace acquire()
        self._sem_empty = threading.Semaphore(buffer_size)
        # full: cuenta cuántos slots llenos hay → consumidor hace acquire()
        self._sem_full = threading.Semaphore(0)

        # Mutex para acceso exclusivo al buffer (sección crítica)
        self._mutex = threading.Condition(threading.Lock())

        # Control de estado
        self._running = False
        self._threads: list[threading.Thread] = []
        self._produced_count = 0
        self._consumed_count = 0
        self._count_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Hilo Productor
    # ------------------------------------------------------------------

    def _producer(self, producer_id: int) -> None:
        """Función ejecutada por cada hilo productor."""
        for i in range(self.n_items):
            # Simular tiempo de producción
            time.sleep(random.randint(50, max(self.delay_ms, 50)) / 1000.0)

            item_value = f"P{producer_id}-item-{i+1}"
            msg = Message(
                sender_pid=1000 + producer_id,
                receiver_pid=None,
                content=item_value,
                message_type="DATA",
            )

            # ── Protocolo de semáforos ─────────────────────────────
            # 1. Decrementar slots vacíos (bloquea si buffer lleno)
            self._sem_empty.acquire()

            # 2. Sección crítica: insertar en buffer
            with self._mutex:
                enqueued = self._channel.send(msg, block=False)
                if enqueued:
                    with self._count_lock:
                        self._produced_count += 1
                    self._on_event(
                        f"[PRODUCTOR-{producer_id}] Produjo '{item_value}' "
                        f"→ buffer={self._channel.size}/{self.buffer_size}"
                    )
                    # 3. Incrementar slots llenos
                    self._sem_full.release()
                else:
                    # Buffer lleno inesperadamente (no debería ocurrir con sem)
                    self._sem_empty.release()  # devolver el slot
                    self._on_event(
                        f"[PRODUCTOR-{producer_id}] Buffer lleno inesperadamente, reintentando."
                    )

        self._on_event(f"[PRODUCTOR-{producer_id}] Finalizó producción ({self.n_items} ítems).")

    # ------------------------------------------------------------------
    # Hilo Consumidor
    # ------------------------------------------------------------------

    def _consumer(self, consumer_id: int) -> None:
        """Función ejecutada por cada hilo consumidor."""
        while True:
            # ── Protocolo de semáforos ─────────────────────────────
            # 1. Decrementar slots llenos (bloquea si buffer vacío)
            self._sem_full.acquire()

            # 2. Sección crítica: extraer del buffer
            with self._mutex:
                msg = self._channel.receive(block=False)

            if msg is None:
                # No debería ocurrir si los semáforos están bien balanceados
                self._sem_full.release()
                continue

            # 3. Verificar sentinel de fin
            if msg.content is _SENTINEL:
                # Propagar sentinel para otros consumidores
                sentinel_msg = Message(
                    sender_pid=-1,
                    receiver_pid=None,
                    content=_SENTINEL,
                    message_type="CONTROL",
                )
                self._channel.send(sentinel_msg, block=False)
                self._sem_full.release()
                self._on_event(
                    f"[CONSUMIDOR-{consumer_id}] Recibió señal de fin. Terminando."
                )
                break

            # 4. Incrementar slots vacíos
            self._sem_empty.release()

            # Simular tiempo de consumo
            time.sleep(random.randint(100, max(self.delay_ms, 100)) / 1000.0)

            with self._count_lock:
                self._consumed_count += 1

            self._on_event(
                f"[CONSUMIDOR-{consumer_id}] Consumió '{msg.content}' "
                f"← buffer={self._channel.size}/{self.buffer_size}"
            )

    # ------------------------------------------------------------------
    # API pública
    # ------------------------------------------------------------------

    def run(self, blocking: bool = True) -> None:
        """
        Lanza la demostración Productor-Consumidor.

        Args:
            blocking: Si True, espera a que todos los hilos finalicen
                      antes de retornar. Si False, retorna inmediatamente.
        """
        if self._running:
            self._on_event("[IPC] La demo ya está en ejecución.")
            return

        self._running = True
        self._produced_count = 0
        self._consumed_count = 0
        self._threads.clear()

        self._on_event(
            f"[IPC] Iniciando Productor-Consumidor: "
            f"{self.n_producers} productor(es), {self.n_consumers} consumidor(es), "
            f"buffer={self.buffer_size}, ítems/productor={self.n_items}"
        )

        # Crear hilos consumidores primero (listos para recibir)
        for cid in range(1, self.n_consumers + 1):
            t = threading.Thread(
                target=self._consumer,
                args=(cid,),
                daemon=True,
                name=f"consumidor-{cid}",
            )
            self._threads.append(t)

        # Crear hilos productores
        for pid in range(1, self.n_producers + 1):
            t = threading.Thread(
                target=self._producer,
                args=(pid,),
                daemon=True,
                name=f"productor-{pid}",
            )
            self._threads.append(t)

        # Iniciar todos
        for t in self._threads:
            t.start()

        if blocking:
            self._wait_and_finalize()

    def _wait_and_finalize(self) -> None:
        """Espera a que los productores terminen y luego envía sentinels."""
        producers = [t for t in self._threads if t.name.startswith("productor")]
        consumers = [t for t in self._threads if t.name.startswith("consumidor")]

        for t in producers:
            t.join()

        # Enviar un sentinel por cada consumidor
        for _ in range(self.n_consumers):
            sentinel_msg = Message(
                sender_pid=-1,
                receiver_pid=None,
                content=_SENTINEL,
                message_type="CONTROL",
            )
            self._sem_empty.acquire()
            self._channel.send(sentinel_msg, block=False)
            self._sem_full.release()

        for t in consumers:
            t.join()

        self._running = False
        total_prod = self.n_producers * self.n_items
        self._on_event(
            f"[IPC] Demo finalizada. "
            f"Producidos={self._produced_count}/{total_prod}, "
            f"Consumidos={self._consumed_count}"
        )

    @property
    def stats(self) -> dict:
        with self._count_lock:
            return {
                "produced": self._produced_count,
                "consumed": self._consumed_count,
                "buffer_size": self.buffer_size,
                "running": self._running,
            }
