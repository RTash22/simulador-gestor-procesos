"""
test_suite.py — Suite de pruebas exhaustivas del Simulador de Gestor de Procesos.

Cubre:
  - PCB: estados, transiciones válidas/inválidas, propiedades
  - ResourcePool: request/release, concurrencia, límites
  - Scheduler: FCFS, SJF, RR, PRIORITY, cambio en caliente
  - EventLogger: thread-safety, niveles, get_entries
  - MessageChannel: send/receive, buffer lleno, estadísticas
  - ProducerConsumerDemo: IPC completo, balanceo producidos/consumidos

Ejecutar:
    python tests/test_suite.py
"""

from __future__ import annotations

import sys
import os
import threading
import time
import traceback
from pathlib import Path

# ── path setup ────────────────────────────────────────────────────────────────
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from core.process   import PCB, ProcessState, ExitReason, InvalidTransitionError, _pid_counter
from core.resource  import ResourcePool, InsufficientResourcesError
from core.scheduler import Scheduler, SchedulingAlgorithm
from ui.logger      import EventLogger, LogLevel
from ipc.channel    import MessageChannel, Message
from ipc.semaphore  import ProducerConsumerDemo

# ── colores ───────────────────────────────────────────────────────────────────
G = "\033[92m"; R = "\033[91m"; Y = "\033[93m"; C = "\033[96m"; D = "\033[2m"; X = "\033[0m"; B = "\033[1m"

# ── contadores globales ───────────────────────────────────────────────────────
_passed = 0
_failed = 0
_errors: list[str] = []

def ok(name: str):
    global _passed
    _passed += 1
    print(f"  {G}✔{X} {name}")

def fail(name: str, reason: str):
    global _failed
    _failed += 1
    _errors.append(f"{name}: {reason}")
    print(f"  {R}✗{X} {name}")
    print(f"    {Y}→ {reason}{X}")

def check(name: str, condition: bool, reason: str = "condición falsa"):
    if condition:
        ok(name)
    else:
        fail(name, reason)

def section(title: str):
    print(f"\n{B}{C}{'─'*55}{X}")
    print(f"{B}{C}  {title}{X}")
    print(f"{B}{C}{'─'*55}{X}")

# ══════════════════════════════════════════════════════════════════════════════
# 1. PCB — Bloque de Control de Proceso
# ══════════════════════════════════════════════════════════════════════════════

def test_pcb():
    section("PCB — Bloque de Control de Proceso")
    _pid_counter.reset()

    # Creación básica
    p = PCB(name="test", burst_time=20, priority=30, memory_mb=512)
    check("PCB crea con estado NEW",              p.state == ProcessState.NEW)
    check("PCB asigna nombre correctamente",      p.name == "test")
    check("PCB burst_time = remaining_time",      p.burst_time == p.remaining_time == 20)
    check("PCB prioridad en rango [0,99]",        0 <= p.priority <= 99)
    check("PCB prioridad clamp >99 → 99",         PCB("x", priority=200).priority == 99)
    check("PCB prioridad clamp <0  → 0",          PCB("x", priority=-5).priority  == 0)
    check("PCB PID autoincremental",              PCB("a").pid < PCB("b").pid)
    check("PCB created_at es float",              isinstance(p.created_at, float))
    check("PCB started_at es None inicialmente",  p.started_at is None)
    check("PCB finished_at es None inicialmente", p.finished_at is None)
    check("PCB exit_reason es None inicialmente", p.exit_reason is None)
    check("PCB history vacío al crear",           len(p.history) == 0)

    # Transiciones válidas
    p2 = PCB("t2", burst_time=10)
    p2.transition(ProcessState.READY)
    check("NEW → READY válido",     p2.state == ProcessState.READY)
    p2.transition(ProcessState.RUNNING)
    check("READY → RUNNING válido", p2.state == ProcessState.RUNNING)
    check("started_at se asigna",   p2.started_at is not None)
    p2.transition(ProcessState.WAITING)
    check("RUNNING → WAITING válido", p2.state == ProcessState.WAITING)
    p2.transition(ProcessState.READY)
    check("WAITING → READY válido",   p2.state == ProcessState.READY)
    p2.transition(ProcessState.TERMINATED)
    check("READY → TERMINATED válido", p2.state == ProcessState.TERMINATED)
    check("finished_at se asigna al terminar", p2.finished_at is not None)
    check("TERMINATED es absorbente (no más transiciones)", True)  # siguiente lo prueba

    # Transiciones inválidas
    try:
        p2.transition(ProcessState.READY)
        fail("TERMINATED → READY debe lanzar InvalidTransitionError", "no lanzó excepción")
    except InvalidTransitionError:
        ok("TERMINATED → READY lanza InvalidTransitionError")

    try:
        PCB("bad").transition(ProcessState.RUNNING)
        fail("NEW → RUNNING debe lanzar InvalidTransitionError", "no lanzó excepción")
    except InvalidTransitionError:
        ok("NEW → RUNNING lanza InvalidTransitionError")

    # terminate() helper
    p3 = PCB("t3")
    p3.terminate(ExitReason.USER_KILL)
    check("terminate() desde NEW llega a TERMINATED", p3.state == ProcessState.TERMINATED)
    check("terminate() asigna exit_reason",           p3.exit_reason == ExitReason.USER_KILL)

    # Propiedades de tiempo
    p4 = PCB("t4", burst_time=100)
    p4.transition(ProcessState.READY)
    p4.transition(ProcessState.RUNNING)
    time.sleep(0.01)
    p4.transition(ProcessState.TERMINATED)
    p4.exit_reason = ExitReason.NORMAL
    check("turnaround_time > 0 tras terminar", p4.turnaround_time is not None and p4.turnaround_time > 0)

    # history
    p5 = PCB("t5")
    p5.transition(ProcessState.READY)
    p5.transition(ProcessState.RUNNING)
    check("history registra transiciones", len(p5.history) == 2)
    check("history formato correcto (3-tupla)", len(p5.history[0]) == 3)

    # repr
    check("__repr__ contiene PID", str(p.pid) in repr(p))


# ══════════════════════════════════════════════════════════════════════════════
# 2. ResourcePool
# ══════════════════════════════════════════════════════════════════════════════

def test_resource_pool():
    section("ResourcePool — Gestión de CPU y Memoria")

    rp = ResourcePool(cpu_cores=2, mem_mb=1024)
    snap = rp.snapshot()
    check("CPU total correcto",   snap.cpu_total == 2)
    check("MEM total correcta",   snap.mem_total_mb == 1024)
    check("CPU usado = 0 inicio", snap.cpu_used == 0)
    check("MEM usada = 0 inicio", snap.mem_used_mb == 0)
    check("cpu_pct = 0.0 inicio", snap.cpu_pct == 0.0)
    check("mem_pct = 0.0 inicio", snap.mem_pct == 0.0)

    # Request exitoso
    rp.request(pid=1, cpu_cores=1, mem_mb=256)
    snap = rp.snapshot()
    check("CPU usado += 1 tras request", snap.cpu_used == 1)
    check("MEM usada += 256 tras request", snap.mem_used_mb == 256)
    check("has_allocation True",          rp.has_allocation(1))
    alloc = rp.get_allocation(1)
    check("get_allocation devuelve (cpu, mem)", alloc == (1, 256))

    # Request duplicado
    try:
        rp.request(pid=1, cpu_cores=1, mem_mb=128)
        fail("request duplicado debe lanzar ValueError", "no lanzó excepción")
    except ValueError:
        ok("request duplicado lanza ValueError")

    # Insuficiente CPU
    try:
        rp.request(pid=99, cpu_cores=5, mem_mb=64)
        fail("CPU insuficiente debe lanzar InsufficientResourcesError", "no lanzó excepción")
    except InsufficientResourcesError as e:
        check("InsufficientResourcesError.resource = 'CPU'", e.resource == "CPU")

    # Insuficiente Memoria
    try:
        rp.request(pid=99, cpu_cores=1, mem_mb=99999)
        fail("Memoria insuficiente debe lanzar InsufficientResourcesError", "no lanzó excepción")
    except InsufficientResourcesError as e:
        check("InsufficientResourcesError.resource = 'Memoria'", e.resource == "Memoria")

    # Release
    rp.release(1)
    snap = rp.snapshot()
    check("CPU libre tras release",    snap.cpu_used == 0)
    check("MEM libre tras release",    snap.mem_used_mb == 0)
    check("has_allocation False",      not rp.has_allocation(1))

    # Release sin asignación
    try:
        rp.release(999)
        fail("release sin asignación debe lanzar KeyError", "no lanzó excepción")
    except KeyError:
        ok("release sin asignación lanza KeyError")

    # Porcentajes
    rp2 = ResourcePool(cpu_cores=4, mem_mb=2000)
    rp2.request(pid=10, cpu_cores=2, mem_mb=1000)
    snap2 = rp2.snapshot()
    check("cpu_pct = 50.0",  snap2.cpu_pct == 50.0)
    check("mem_pct = 50.0",  snap2.mem_pct == 50.0)
    check("cpu_free = 2",    snap2.cpu_free == 2)
    check("mem_free = 1000", snap2.mem_free_mb == 1000)

    # Concurrencia: múltiples hilos haciendo request/release
    rp3 = ResourcePool(cpu_cores=10, mem_mb=10240)
    errors_concurrent = []
    def concurrent_alloc(pid):
        try:
            rp3.request(pid=pid, cpu_cores=1, mem_mb=128)
            time.sleep(0.005)
            rp3.release(pid)
        except Exception as exc:
            errors_concurrent.append(str(exc))

    threads = [threading.Thread(target=concurrent_alloc, args=(i,)) for i in range(8)]
    for t in threads: t.start()
    for t in threads: t.join()
    check("Concurrencia sin errores en ResourcePool", len(errors_concurrent) == 0,
          f"Errores: {errors_concurrent}")
    snap3 = rp3.snapshot()
    check("ResourcePool vuelve a 0 tras concurrencia", snap3.cpu_used == 0 and snap3.mem_used_mb == 0)


# ══════════════════════════════════════════════════════════════════════════════
# 3. Scheduler
# ══════════════════════════════════════════════════════════════════════════════

def test_scheduler():
    section("Scheduler — Algoritmos de Planificación")

    def make_sched(alg=SchedulingAlgorithm.FCFS, cores=4, mem=8192):
        rp = ResourcePool(cpu_cores=cores, mem_mb=mem)
        lg = EventLogger(max_entries=200)
        return Scheduler(resource_pool=rp, algorithm=alg, quantum_ms=4,
                         on_event=lambda m: lg.info(m)), rp, lg

    # ── FCFS: orden de llegada ──────────────────────────────────────────
    sched, rp, lg = make_sched(SchedulingAlgorithm.FCFS)
    p1 = PCB("p1", burst_time=5,  priority=50, memory_mb=128)
    p2 = PCB("p2", burst_time=10, priority=50, memory_mb=128)
    p3 = PCB("p3", burst_time=3,  priority=50, memory_mb=128)
    sched.add_process(p1)
    sched.add_process(p2)
    sched.add_process(p3)
    check("FCFS: get_all devuelve 3 procesos", len(sched.get_all()) == 3)
    check("FCFS: get_active devuelve activos",  len(sched.get_active()) >= 1)

    # Esperar a que terminen
    time.sleep(0.5)
    all_p = sched.get_all()
    check("FCFS: todos terminan eventualmente",
          all(p.state == ProcessState.TERMINATED for p in all_p))

    # ── SJF: el más corto primero ───────────────────────────────────────
    sched2, rp2, _ = make_sched(SchedulingAlgorithm.SJF, cores=1)
    pa = PCB("long",  burst_time=30, priority=50, memory_mb=64)
    pb = PCB("short", burst_time=5,  priority=50, memory_mb=64)
    sched2.add_process(pa)
    sched2.add_process(pb)
    time.sleep(0.05)
    # El short debería despachar antes o estar en running/terminated
    check("SJF: procesos añadidos correctamente", len(sched2.get_all()) == 2)

    # ── RR: quantum ─────────────────────────────────────────────────────
    sched3, rp3, _ = make_sched(SchedulingAlgorithm.RR, cores=2)
    sched3.quantum_ms = 5
    pr1 = PCB("rr1", burst_time=20, priority=50, memory_mb=64)
    pr2 = PCB("rr2", burst_time=20, priority=50, memory_mb=64)
    sched3.add_process(pr1)
    sched3.add_process(pr2)
    time.sleep(0.05)
    check("RR: procesos añadidos correctamente", len(sched3.get_all()) == 2)

    # ── PRIORITY ────────────────────────────────────────────────────────
    sched4, rp4, _ = make_sched(SchedulingAlgorithm.PRIORITY, cores=1)
    ph = PCB("high",   burst_time=5, priority=10, memory_mb=64)  # alta prioridad (menor nro)
    pl = PCB("low",    burst_time=5, priority=90, memory_mb=64)
    sched4.add_process(ph)
    sched4.add_process(pl)
    time.sleep(0.05)
    check("PRIORITY: procesos añadidos correctamente", len(sched4.get_all()) == 2)

    # ── Cambio de algoritmo en caliente ────────────────────────────────
    sched5, _, _ = make_sched(SchedulingAlgorithm.FCFS)
    check("Algoritmo inicial FCFS", sched5.algorithm == SchedulingAlgorithm.FCFS)
    sched5.change_algorithm(SchedulingAlgorithm.SJF)
    check("Cambio a SJF exitoso",   sched5.algorithm == SchedulingAlgorithm.SJF)
    sched5.change_algorithm(SchedulingAlgorithm.RR)
    check("Cambio a RR exitoso",    sched5.algorithm == SchedulingAlgorithm.RR)
    sched5.change_algorithm(SchedulingAlgorithm.PRIORITY)
    check("Cambio a PRIORITY exitoso", sched5.algorithm == SchedulingAlgorithm.PRIORITY)

    # ── terminate_process ───────────────────────────────────────────────
    sched6, _, _ = make_sched()
    pt = PCB("killme", burst_time=100, memory_mb=64)
    sched6.add_process(pt)
    time.sleep(0.05)
    result = sched6.terminate_process(pt.pid, ExitReason.USER_KILL)
    check("terminate_process devuelve True",         result is True)
    check("Proceso terminado en estado TERMINATED",  pt.state == ProcessState.TERMINATED)
    check("exit_reason = USER_KILL",                 pt.exit_reason == ExitReason.USER_KILL)

    result2 = sched6.terminate_process(99999)
    check("terminate_process PID inexistente → False", result2 is False)

    # ── ResourcePool vuelve a 0 si un proceso termina ───────────────────
    sched7, rp7, _ = make_sched(cores=1, mem=512)
    pq = PCB("quick", burst_time=2, memory_mb=64)
    sched7.add_process(pq)
    time.sleep(0.2)
    snap = rp7.snapshot()
    check("Recursos liberados tras terminación natural",
          snap.cpu_used == 0 and snap.mem_used_mb == 0)


# ══════════════════════════════════════════════════════════════════════════════
# 4. EventLogger
# ══════════════════════════════════════════════════════════════════════════════

def test_logger():
    section("EventLogger — Registro de Eventos")

    lg = EventLogger(max_entries=50)
    check("Logger vacío al inicio", lg.count == 0)

    lg.info("mensaje info")
    lg.warning("mensaje warn")
    lg.error("mensaje error")
    check("count = 3 tras 3 logs", lg.count == 3)

    entries = lg.get_entries()
    check("get_entries devuelve lista", isinstance(entries, list))
    check("get_entries tiene 3 items",  len(entries) == 3)

    # Filtro por nivel
    info_entries = lg.get_entries(level=LogLevel.INFO)
    check("Filtro INFO da 1 entrada",    len(info_entries) == 1)
    warn_entries = lg.get_entries(level=LogLevel.WARNING)
    check("Filtro WARNING da 1 entrada", len(warn_entries) == 1)

    # last_n
    for i in range(10):
        lg.info(f"msg {i}")
    last5 = lg.get_entries(last_n=5)
    check("last_n=5 devuelve 5 entradas", len(last5) == 5)

    # maxlen descarta entradas viejas
    lg2 = EventLogger(max_entries=3)
    for i in range(10):
        lg2.info(f"overflow {i}")
    check("Buffer respeta maxlen=3", lg2.count == 3)

    # format_all
    formatted = lg.format_all(last_n=3)
    check("format_all devuelve str", isinstance(formatted, str))
    check("format_all no vacío",     len(formatted) > 0)

    # clear
    lg.clear()
    check("clear() vacía buffer", lg.count == 0)

    # Thread-safety: 10 hilos escriben simultáneamente
    lg3 = EventLogger(max_entries=1000)
    def spam_log(n):
        for i in range(20):
            lg3.info(f"hilo-{n} msg-{i}")
    threads = [threading.Thread(target=spam_log, args=(i,)) for i in range(10)]
    for t in threads: t.start()
    for t in threads: t.join()
    check("Thread-safety: 200 entradas sin pérdidas", lg3.count == 200)

    # Callback
    received = []
    lg4 = EventLogger(on_new_entry=lambda e: received.append(e.message))
    lg4.info("con callback")
    check("Callback invocado en info()", len(received) == 1 and received[0] == "con callback")

    # context manager
    with EventLogger() as lg5:
        lg5.info("dentro de context manager")
    check("Context manager no lanza excepción", True)

    # LogEntry.formatted
    lg6 = EventLogger()
    lg6.info("formato test")
    entry = lg6.get_entries()[0]
    fmt = entry.formatted()
    check("formatted contiene nivel",   "INFO" in fmt)
    check("formatted contiene mensaje", "formato test" in fmt)


# ══════════════════════════════════════════════════════════════════════════════
# 5. MessageChannel
# ══════════════════════════════════════════════════════════════════════════════

def test_channel():
    section("MessageChannel — Canal IPC")

    ch = MessageChannel("test", maxsize=3)
    check("Canal vacío al inicio",  ch.is_empty)
    check("size = 0 al inicio",     ch.size == 0)
    check("is_full = False inicio", not ch.is_full)

    msg1 = Message(sender_pid=1, receiver_pid=2, content="hola", message_type="DATA")
    result = ch.send(msg1)
    check("send() devuelve True en canal con espacio", result is True)
    check("size = 1 tras send",  ch.size == 1)
    check("is_empty = False",    not ch.is_empty)

    # Llenar el canal
    ch.send(Message(1, 2, "msg2"))
    ch.send(Message(1, 2, "msg3"))
    check("is_full = True con maxsize=3", ch.is_full)

    # send sin bloqueo en canal lleno
    result_full = ch.send(Message(1, 2, "overflow"), block=False)
    check("send() en canal lleno → False (no bloqueo)", result_full is False)

    # receive
    recv = ch.receive(block=False)
    check("receive devuelve Message",        isinstance(recv, Message))
    check("receive devuelve primer mensaje", recv.content == "hola")
    check("size = 2 tras receive",           ch.size == 2)

    # Vaciar
    ch.receive(block=False)
    ch.receive(block=False)
    check("Canal vacío tras 3 receives", ch.is_empty)

    # receive en canal vacío sin bloqueo
    none_msg = ch.receive(block=False)
    check("receive en vacío → None (no bloqueo)", none_msg is None)

    # stats
    stats = ch.stats
    check("stats tiene claves correctas",
          all(k in stats for k in ("channel","sent","received","pending")))
    check("stats.sent = 3 (exitosos)",    stats["sent"] == 3)
    check("stats.received = 3",           stats["received"] == 3)

    # Canal ilimitado (maxsize=0)
    ch2 = MessageChannel("unlimited", maxsize=0)
    for i in range(100):
        ch2.send(Message(0, None, i))
    check("Canal ilimitado acepta 100 msgs", ch2.size == 100)

    # repr
    check("repr contiene nombre", "test" in repr(ch) or "unlimited" in repr(ch2))


# ══════════════════════════════════════════════════════════════════════════════
# 6. ProducerConsumerDemo — IPC completo
# ══════════════════════════════════════════════════════════════════════════════

def test_ipc():
    section("ProducerConsumerDemo — IPC Productor-Consumidor")

    events = []
    def on_ev(msg): events.append(msg)

    # Caso básico: 1 prod, 1 cons, 4 items
    demo = ProducerConsumerDemo(
        buffer_size=3, n_producers=1, n_consumers=1,
        n_items=4, on_event=on_ev, delay_ms=50,
    )
    demo.run(blocking=True)
    st = demo.stats
    check("1P-1C: producidos = n_items (4)",         st["produced"] == 4)
    check("1P-1C: consumidos = producidos",          st["consumed"] == st["produced"])
    check("1P-1C: buffer_size correcto",             st["buffer_size"] == 3)
    check("1P-1C: running=False tras terminar",      st["running"] is False)
    check("1P-1C: eventos generados > 0",            len(events) > 0)

    # Caso 2 productores, 2 consumidores
    events2 = []
    demo2 = ProducerConsumerDemo(
        buffer_size=4, n_producers=2, n_consumers=2,
        n_items=5, on_event=lambda m: events2.append(m), delay_ms=80,
    )
    demo2.run(blocking=True)
    st2 = demo2.stats
    check("2P-2C: producidos = 10 (2×5)",    st2["produced"] == 10)
    check("2P-2C: consumidos = producidos",  st2["consumed"] == st2["produced"])

    # Caso asimétrico: 3 productores, 1 consumidor
    demo3 = ProducerConsumerDemo(
        buffer_size=5, n_producers=3, n_consumers=1,
        n_items=3, on_event=lambda m: None, delay_ms=60,
    )
    demo3.run(blocking=True)
    st3 = demo3.stats
    check("3P-1C: producidos = 9 (3×3)",   st3["produced"] == 9)
    check("3P-1C: consumidos = producidos", st3["consumed"] == st3["produced"])

    # stats cuando delay_ms < 50 (bug fix verificado)
    demo4 = ProducerConsumerDemo(
        buffer_size=2, n_producers=1, n_consumers=1,
        n_items=3, on_event=lambda m: None, delay_ms=10,
    )
    demo4.run(blocking=True)
    st4 = demo4.stats
    check("delay_ms=10 no falla (bug fix)",  st4["produced"] == 3)
    check("delay_ms=10: consumidos correcto", st4["consumed"] == 3)


# ══════════════════════════════════════════════════════════════════════════════
# RESUMEN FINAL
# ══════════════════════════════════════════════════════════════════════════════

def run_all():
    print(f"\n{B}{C}{'═'*55}")
    print(f"  SUITE DE PRUEBAS — Simulador de Gestor de Procesos")
    print(f"{'═'*55}{X}\n")

    suites = [
        ("PCB",                test_pcb),
        ("ResourcePool",       test_resource_pool),
        ("Scheduler",          test_scheduler),
        ("EventLogger",        test_logger),
        ("MessageChannel",     test_channel),
        ("ProducerConsumer",   test_ipc),
    ]

    for name, fn in suites:
        try:
            fn()
        except Exception as exc:
            fail(f"[CRASH en {name}]", traceback.format_exc())

    print(f"\n{B}{'═'*55}{X}")
    total = _passed + _failed
    pct   = (_passed / total * 100) if total else 0
    color = G if _failed == 0 else R
    print(f"  {color}{B}Resultado: {_passed}/{total} pruebas pasaron ({pct:.0f}%){X}")
    if _errors:
        print(f"\n  {R}Fallos:{X}")
        for e in _errors:
            print(f"    {Y}• {e}{X}")
    print(f"{B}{'═'*55}{X}\n")
    sys.exit(0 if _failed == 0 else 1)


if __name__ == "__main__":
    run_all()
