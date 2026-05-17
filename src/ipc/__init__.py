"""
ipc — Comunicación y Sincronización entre Procesos (Inter-Process Communication).

Submódulos:
    channel   : MessageChannel basado en queue.Queue
    semaphore : ProducerConsumerDemo basado en threading.Semaphore/Condition
"""
from .channel import MessageChannel
from .semaphore import ProducerConsumerDemo

__all__ = ["MessageChannel", "ProducerConsumerDemo"]
