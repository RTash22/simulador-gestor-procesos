"""
core — Núcleo del simulador de gestor de procesos.

Submódulos:
    process   : PCB, ProcessState, ExitReason, InvalidTransitionError
    scheduler : Scheduler (FCFS, SJF, RR, Priority)
    resource  : ResourcePool (CPU + Memoria)
"""
from .process import PCB, ProcessState, ExitReason, InvalidTransitionError
from .scheduler import Scheduler, SchedulingAlgorithm
from .resource import ResourcePool

__all__ = [
    "PCB",
    "ProcessState",
    "ExitReason",
    "InvalidTransitionError",
    "Scheduler",
    "SchedulingAlgorithm",
    "ResourcePool",
]
