"""
tests/test_all.py — Suite de pruebas completo del Simulador de Gestor de Procesos.

Cubre:
  - PCB: estados, transiciones válidas/inválidas, métricas de tiempo
  - ResourcePool: request/release, sobreasignación, doble-asignación
  - Scheduler: add_process, step(), terminate, algoritmos, toggle auto
  - MessageChannel: send/receive bloqueante y no-bloqueante
  - ProducerConsumerDemo: ejecución completa con validación de conteo

Ejecutar con:
    python -m pytest src/tests/test_all.py -v
  o:
    python src/tests/test_all.py
"""

from __future__ import annotations

import sys
import os
import threading
import time
import traceback

# Ajustar path para importar desde src/
_SRC = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

from core.process import (
    PCB, ProcessState, ExitReason,
    InvalidTransitionError, _pid_counter,
)
from core.resource import ResourcePool, InsufficientResourcesError
from core.scheduler import Scheduler, SchedulingAlgorithm
from ipc.channel import MessageChannel, Message
from ipc.semaphore import ProducerConsumerDemo


# ─────────────────────────────────────────────────────────────────────
# Mini framework de pruebas (sin dependencias externas)
# ─────────────────────────────────────────────────────────────────────

_PASS = 0
_FAIL = 0
_ERRORS: list[str] = []


def _run(name: str, fn):
    global _PASS, _FAIL
    try:
        fn()
        print(f"  ✅  {name}")
        _PASS += 1
    except AssertionError as e:
        print(f"  ❌  {name}  →  {e}")
        _FAIL += 1
        _ERRORS.append(f"{name}: AssertionError: {e}")
    except Exception as e:
        print(f"  💥  {name}  →  {type(e).__name__}: {e}")
        _FAIL += 1
        _ERRORS.append(f"{name}: {type(e).__name__}: {e}\n{traceback.format_exc()}")


def section(title: str):
    print(f"\n{'═'*55}")
    print(f"  {title}")
    print(f"{'═'*55}")


def assert_eq(a, b, msg=""):
    assert a == b, f"Esperado {b!r}, obtenido {a!r}. {msg}"


def assert_raises(exc_type, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
        assert False, f"Se esperaba {exc_type.__name__} pero no se lanzó"
    except exc_type:
        pass


# ─────────────────────────────────────────────────────────────────────
# Helpers de setup
# ─────────────────────────────────────────────────────────────────────

def _make_pool(cpu=2, mem=4096):
    return ResourcePool(cpu_cores=cpu, mem_mb=mem)


def _make_scheduler(pool=None, alg=SchedulingAlgorithm.FCFS, auto=False):
    if pool is None:
        pool = _make_pool()
    return Scheduler(resource_pool=pool, algorithm=alg, auto_dispatch=auto)


def _make_pcb(name="test", burst=10, priority=50, mem=128):
    return PCB(name=name, burst_time=burst, priority=priority, memory_mb=mem)


# ─────────────────────────────────────────────────────────────────────
# SECCIÓN 1 — PCB & Process States
# ─────────────────────────────────────────────────────────────────────

section("1. PCB — Bloque de Control de Proceso")


def t_pcb_initial_state():
    p = _make_pcb("p1")
    assert_eq(p.state, ProcessState.NEW)
    assert p.pid > 0
    assert_eq(p.name, "p1")
    assert p.started_at is None
    assert p.finished_at is None
    assert p.exit_reason is None


def t_pcb_valid_transitions():
    p = _make_pcb("p2")
    p.transition(ProcessState.READY)
    assert_eq(p.state, ProcessState.READY)
    p.transition(ProcessState.RUNNING)
    assert_eq(p.state, ProcessState.RUNNING)
    assert p.started_at is not None
    p.transition(ProcessState.TERMINATED)
    assert_eq(p.state, ProcessState.TERMINATED)
    assert p.finished_at is not None


def t_pcb_invalid_transition_new_to_running():
    p = _make_pcb("p3")
    assert_raises(InvalidTransitionError, p.transition, ProcessState.RUNNING)


def t_pcb_invalid_transition_terminated_to_ready():
    p = _make_pcb("p4")
    p.transition(ProcessState.READY)
    p.transition(ProcessState.RUNNING)
    p.transition(ProcessState.TERMINATED)
    assert_raises(InvalidTransitionError, p.transition, ProcessState.READY)


def t_pcb_waiting_transition():
    p = _make_pcb("p5")
    p.transition(ProcessState.READY)
    p.transition(ProcessState.RUNNING)
    p.transition(ProcessState.WAITING)
    assert_eq(p.state, ProcessState.WAITING)
    p.transition(ProcessState.READY)
    assert_eq(p.state, ProcessState.READY)


def t_pcb_terminate_from_new():
    p = _make_pcb("p6")
    p.terminate(ExitReason.USER_KILL)
    assert_eq(p.state, ProcessState.TERMINATED)
    assert_eq(p.exit_reason, ExitReason.USER_KILL)


def t_pcb_turnaround_time():
    p = _make_pcb("p7", burst=100)
    p.transition(ProcessState.READY)
    p.transition(ProcessState.RUNNING)
    time.sleep(0.05)
    p.transition(ProcessState.TERMINATED)
    assert p.turnaround_time is not None
    assert p.turnaround_time > 0


def t_pcb_priority_clamped():
    p1 = PCB(name="hi", priority=-5)
    p2 = PCB(name="lo", priority=200)
    assert_eq(p1.priority, 0)
    assert_eq(p2.priority, 99)


def t_pcb_history_recorded():
    p = _make_pcb("ph")
    p.transition(ProcessState.READY)
    p.transition(ProcessState.RUNNING)
    p.transition(ProcessState.TERMINATED)
    assert len(p.history) == 3


_run("Estado inicial NEW",              t_pcb_initial_state)
_run("Transiciones válidas completas",  t_pcb_valid_transitions)
_run("NEW→RUNNING inválido",            t_pcb_invalid_transition_new_to_running)
_run("TERMINATED→READY inválido",       t_pcb_invalid_transition_terminated_to_ready)
_run("Transición WAITING",              t_pcb_waiting_transition)
_run("terminate() desde NEW",           t_pcb_terminate_from_new)
_run("turnaround_time calculado",       t_pcb_turnaround_time)
_run("Prioridad clampea 0-99",          t_pcb_priority_clamped)
_run("Historial de transiciones",       t_pcb_history_recorded)


# ─────────────────────────────────────────────────────────────────────
# SECCIÓN 2 — ResourcePool
# ─────────────────────────────────────────────────────────────────────

section("2. ResourcePool — Gestor de Recursos")


def t_resource_initial_snapshot():
    pool = _make_pool(cpu=2, mem=1024)
    snap = pool.snapshot()
    assert_eq(snap.cpu_total, 2)
    assert_eq(snap.mem_total_mb, 1024)
    assert_eq(snap.cpu_used, 0)
    assert_eq(snap.mem_used_mb, 0)


def t_resource_request_and_release():
    pool = _make_pool(cpu=2, mem=1024)
    pool.request(pid=1, cpu_cores=1, mem_mb=256)
    snap = pool.snapshot()
    assert_eq(snap.cpu_used, 1)
    assert_eq(snap.mem_used_mb, 256)
    pool.release(pid=1)
    snap2 = pool.snapshot()
    assert_eq(snap2.cpu_used, 0)
    assert_eq(snap2.mem_used_mb, 0)


def t_resource_insufficient_cpu():
    pool = _make_pool(cpu=1, mem=4096)
    pool.request(pid=10, cpu_cores=1, mem_mb=128)
    assert_raises(InsufficientResourcesError, pool.request, 11, 1, 128)
    pool.release(10)


def t_resource_insufficient_mem():
    pool = _make_pool(cpu=4, mem=512)
    assert_raises(InsufficientResourcesError, pool.request, 20, 1, 1024)


def t_resource_double_allocation():
    pool = _make_pool()
    pool.request(pid=30, cpu_cores=1, mem_mb=128)
    assert_raises(ValueError, pool.request, 30, 1, 128)
    pool.release(30)


def t_resource_release_unallocated():
    pool = _make_pool()
    assert_raises(KeyError, pool.release, 999)


def t_resource_has_allocation():
    pool = _make_pool()
    assert not pool.has_allocation(50)
    pool.request(pid=50, cpu_cores=1, mem_mb=64)
    assert pool.has_allocation(50)
    pool.release(50)
    assert not pool.has_allocation(50)


def t_resource_pct():
    pool = _make_pool(cpu=2, mem=1000)
    pool.request(pid=60, cpu_cores=1, mem_mb=500)
    snap = pool.snapshot()
    assert_eq(snap.cpu_pct, 50.0)
    assert_eq(snap.mem_pct, 50.0)
    pool.release(60)


_run("Snapshot inicial correcto",          t_resource_initial_snapshot)
_run("request() y release() básicos",      t_resource_request_and_release)
_run("InsufficientResources CPU",          t_resource_insufficient_cpu)
_run("InsufficientResources Memoria",      t_resource_insufficient_mem)
_run("Doble asignación lanza ValueError",  t_resource_double_allocation)
_run("Release sin asignación → KeyError",  t_resource_release_unallocated)
_run("has_allocation() correcto",          t_resource_has_allocation)
_run("Porcentajes de uso calculados",      t_resource_pct)


# ─────────────────────────────────────────────────────────────────────
# SECCIÓN 3 — Scheduler
# ─────────────────────────────────────────────────────────────────────

section("3. Scheduler — Planificador de CPU")


def t_sched_add_stays_ready():
    """En modo manual, los procesos deben quedarse en READY."""
    s = _make_scheduler(auto=False)
    p = _make_pcb("proc_a", burst=50)
    s.add_process(p)
    assert_eq(p.state, ProcessState.READY)
    assert_eq(len(s.ready_queue), 1)
    assert s.running is None


def t_sched_step_dispatches():
    """step() debe pasar el proceso a RUNNING."""
    s = _make_scheduler(auto=False)
    p = _make_pcb("proc_b", burst=200)
    s.add_process(p)
    result = s.step()
    assert result is True
    assert_eq(p.state, ProcessState.RUNNING)
    assert s.running is p


def t_sched_step_empty_queue():
    """step() sobre cola vacía retorna False."""
    s = _make_scheduler(auto=False)
    result = s.step()
    assert result is False


def t_sched_step_cpu_busy():
    """step() cuando CPU ocupada retorna False."""
    s = _make_scheduler(auto=False)
    p1 = _make_pcb("busy", burst=5000)
    p2 = _make_pcb("wait", burst=100)
    s.add_process(p1)
    s.add_process(p2)
    s.step()  # despacha p1
    result = s.step()  # CPU ocupada
    assert result is False


def t_sched_auto_dispatch():
    """En modo auto, el proceso se despacha automáticamente al agregarlo."""
    s = _make_scheduler(auto=True)
    p = _make_pcb("auto_proc", burst=5000)
    s.add_process(p)
    time.sleep(0.05)
    assert_eq(p.state, ProcessState.RUNNING)


def t_sched_process_terminates():
    """Un proceso con burst pequeño debe terminar solo."""
    s = _make_scheduler(auto=False)
    p = _make_pcb("short", burst=1)
    s.add_process(p)
    s.step()
    time.sleep(0.3)  # burst=1ms → duerme 0.05s
    assert_eq(p.state, ProcessState.TERMINATED)
    assert_eq(p.exit_reason, ExitReason.NORMAL)
    assert s.running is None


def t_sched_terminate_ready_process():
    """Terminar un proceso que está en READY lo remueve de la cola."""
    s = _make_scheduler(auto=False)
    p = _make_pcb("kill_ready", burst=100)
    s.add_process(p)
    ok = s.terminate_process(p.pid, ExitReason.USER_KILL)
    assert ok is True
    assert_eq(p.state, ProcessState.TERMINATED)
    assert_eq(len(s.ready_queue), 0)


def t_sched_terminate_nonexistent():
    s = _make_scheduler(auto=False)
    ok = s.terminate_process(99999)
    assert ok is False


def t_sched_fcfs_order():
    """FCFS debe despachar en orden de llegada."""
    s = _make_scheduler(auto=False, alg=SchedulingAlgorithm.FCFS)
    p1 = _make_pcb("first",  burst=5000)
    p2 = _make_pcb("second", burst=5000)
    p3 = _make_pcb("third",  burst=5000)
    s.add_process(p1)
    s.add_process(p2)
    s.add_process(p3)
    s.step()
    assert s.running is p1


def t_sched_sjf_order():
    """SJF debe elegir el proceso con menor burst restante."""
    s = _make_scheduler(auto=False, alg=SchedulingAlgorithm.SJF)
    p_long  = _make_pcb("long",  burst=5000)
    p_short = _make_pcb("short", burst=10)
    p_mid   = _make_pcb("mid",   burst=500)
    s.add_process(p_long)
    s.add_process(p_short)
    s.add_process(p_mid)
    s.step()
    assert s.running is p_short, f"SJF debió elegir p_short, eligió {s.running}"


def t_sched_priority_order():
    """PRIORITY debe elegir prioridad más baja numéricamente."""
    s = _make_scheduler(auto=False, alg=SchedulingAlgorithm.PRIORITY)
    p_low  = _make_pcb("low_pri",  burst=5000, priority=80)
    p_high = _make_pcb("high_pri", burst=5000, priority=10)
    p_mid  = _make_pcb("mid_pri",  burst=5000, priority=50)
    s.add_process(p_low)
    s.add_process(p_high)
    s.add_process(p_mid)
    s.step()
    assert s.running is p_high, f"PRIORITY debió elegir p_high (prio=10), eligió {s.running}"


def t_sched_rr_preemption():
    """RR debe preemptar y re-encolar si remaining_time > quantum."""
    pool = _make_pool(cpu=1, mem=4096)
    s = Scheduler(resource_pool=pool, algorithm=SchedulingAlgorithm.RR,
                  quantum_ms=2, auto_dispatch=False)
    p = _make_pcb("rr_proc", burst=10)
    s.add_process(p)
    s.step()
    time.sleep(0.4)  # 2ms*0.05 = 0.1s + margen
    # Debe haber vuelto a READY con tiempo reducido
    assert p.remaining_time < 10 or p.state == ProcessState.TERMINATED


def t_sched_toggle_auto():
    s = _make_scheduler(auto=False)
    assert s.auto_dispatch is False
    new_val = s.toggle_auto_dispatch()
    assert new_val is True
    assert s.auto_dispatch is True
    s.toggle_auto_dispatch()
    assert s.auto_dispatch is False


def t_sched_get_active_excludes_terminated():
    s = _make_scheduler(auto=False)
    p1 = _make_pcb("a1", burst=100)
    p2 = _make_pcb("a2", burst=100)
    s.add_process(p1)
    s.add_process(p2)
    s.terminate_process(p1.pid)
    active = s.get_active()
    assert p1 not in active
    assert p2 in active


def t_sched_resource_freed_after_terminate():
    pool = _make_pool(cpu=1, mem=4096)
    s = Scheduler(resource_pool=pool, algorithm=SchedulingAlgorithm.FCFS,
                  auto_dispatch=False)
    p = _make_pcb("res_test", burst=5000, mem=256)
    s.add_process(p)
    s.step()  # asigna recursos
    assert_eq(pool.snapshot().cpu_used, 1)
    s.terminate_process(p.pid)
    assert_eq(pool.snapshot().cpu_used, 0)
    assert_eq(pool.snapshot().mem_used_mb, 0)


_run("Proceso queda en READY (modo manual)",    t_sched_add_stays_ready)
_run("step() despacha a RUNNING",              t_sched_step_dispatches)
_run("step() cola vacía → False",              t_sched_step_empty_queue)
_run("step() CPU ocupada → False",             t_sched_step_cpu_busy)
_run("auto_dispatch despacha inmediatamente",  t_sched_auto_dispatch)
_run("Proceso corto termina solo",             t_sched_process_terminates)
_run("terminate() proceso en READY",           t_sched_terminate_ready_process)
_run("terminate() PID inexistente → False",    t_sched_terminate_nonexistent)
_run("FCFS respeta orden de llegada",          t_sched_fcfs_order)
_run("SJF elige menor burst",                  t_sched_sjf_order)
_run("PRIORITY elige menor prioridad numérica",t_sched_priority_order)
_run("RR preempta y re-encola",                t_sched_rr_preemption)
_run("toggle_auto_dispatch() alterna",         t_sched_toggle_auto)
_run("get_active() excluye terminados",        t_sched_get_active_excludes_terminated)
_run("Recursos liberados al terminar proceso", t_sched_resource_freed_after_terminate)


# ─────────────────────────────────────────────────────────────────────
# SECCIÓN 4 — MessageChannel
# ─────────────────────────────────────────────────────────────────────

section("4. MessageChannel — Canal IPC")


def _msg(content="hello", sender=1, receiver=2):
    return Message(sender_pid=sender, receiver_pid=receiver, content=content)


def t_channel_send_receive():
    ch = MessageChannel("test", maxsize=5)
    m = _msg("data1")
    ok = ch.send(m)
    assert ok is True
    received = ch.receive(block=False)
    assert received is m


def t_channel_nonblocking_full():
    ch = MessageChannel("small", maxsize=2)
    ch.send(_msg("a"))
    ch.send(_msg("b"))
    ok = ch.send(_msg("c"), block=False)
    assert ok is False


def t_channel_nonblocking_empty():
    ch = MessageChannel("empty", maxsize=5)
    result = ch.receive(block=False)
    assert result is None


def t_channel_size():
    ch = MessageChannel("sized", maxsize=10)
    assert_eq(ch.size, 0)
    ch.send(_msg("x"))
    ch.send(_msg("y"))
    assert_eq(ch.size, 2)
    ch.receive()
    assert_eq(ch.size, 1)


def t_channel_fifo_order():
    ch = MessageChannel("fifo", maxsize=10)
    for i in range(5):
        ch.send(_msg(f"item-{i}"))
    for i in range(5):
        m = ch.receive()
        assert_eq(m.content, f"item-{i}")


def t_channel_stats():
    ch = MessageChannel("stats", maxsize=10)
    ch.send(_msg("s1"))
    ch.send(_msg("s2"))
    ch.receive()
    s = ch.stats
    assert_eq(s["sent"], 2)
    assert_eq(s["received"], 1)
    assert_eq(s["pending"], 1)


_run("send() y receive() básico",         t_channel_send_receive)
_run("send() no-bloqueante canal lleno",  t_channel_nonblocking_full)
_run("receive() no-bloqueante vacío",     t_channel_nonblocking_empty)
_run("size() correcto",                   t_channel_size)
_run("Orden FIFO garantizado",            t_channel_fifo_order)
_run("stats() correcto",                  t_channel_stats)


# ─────────────────────────────────────────────────────────────────────
# SECCIÓN 5 — ProducerConsumerDemo
# ─────────────────────────────────────────────────────────────────────

section("5. ProducerConsumerDemo — IPC Semáforos")


def t_ipc_basic_run():
    """Demo básica: 1 productor, 1 consumidor, 4 ítems."""
    events = []
    demo = ProducerConsumerDemo(
        buffer_size=3, n_producers=1, n_consumers=1,
        n_items=4, on_event=events.append, delay_ms=50,
    )
    demo.run(blocking=True)
    stats = demo.stats
    assert_eq(stats["produced"], 4)
    assert_eq(stats["consumed"], 4)


def t_ipc_multi_producer_consumer():
    """2 productores × 3 ítems = 6 total producidos y consumidos."""
    demo = ProducerConsumerDemo(
        buffer_size=4, n_producers=2, n_consumers=2,
        n_items=3, on_event=lambda _: None, delay_ms=50,
    )
    demo.run(blocking=True)
    stats = demo.stats
    assert_eq(stats["produced"], 6)
    assert_eq(stats["consumed"], 6)


def t_ipc_no_deadlock():
    """Buffer más pequeño que los productores — no debe colgarse."""
    done = threading.Event()

    def run():
        demo = ProducerConsumerDemo(
            buffer_size=2, n_producers=3, n_consumers=2,
            n_items=4, on_event=lambda _: None, delay_ms=30,
        )
        demo.run(blocking=True)
        done.set()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout=15)
    assert done.is_set(), "Demo se colgó (posible deadlock)"


_run("Demo básica 1P-1C balance correcto",    t_ipc_basic_run)
_run("Demo multi 2P-2C balance correcto",     t_ipc_multi_producer_consumer)
_run("Sin deadlock buffer pequeño 3P-2C",     t_ipc_no_deadlock)


# ─────────────────────────────────────────────────────────────────────
# Resumen final
# ─────────────────────────────────────────────────────────────────────

total = _PASS + _FAIL
print(f"\n{'═'*55}")
print(f"  RESULTADO: {_PASS}/{total} pruebas pasaron")
if _FAIL:
    print(f"  FALLIDOS : {_FAIL}")
    for e in _ERRORS:
        print(f"\n    • {e}")
else:
    print("  ¡Todas las pruebas pasaron! 🎉")
print(f"{'═'*55}\n")

sys.exit(0 if _FAIL == 0 else 1)
