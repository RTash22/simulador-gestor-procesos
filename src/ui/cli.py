"""
ui.cli — Interfaz de Usuario por Consola (CLI).

Implementa un menú interactivo con bucle while True que integra
todos los módulos del simulador:
    [1] Crear proceso
    [2] Listar procesos
    [3] Terminar proceso
    [4] Ver recursos
    [5] Ver log de eventos
    [6] Cambiar algoritmo de planificación
    [7] Avanzar planificador (ejecutar 1 proceso)
    [8] Ejecutar demo Productor-Consumidor
    [9] Alternar modo auto/manual
    [0] Salir
"""

from __future__ import annotations

import random
import sys
import threading
import time
from typing import Optional

# Imports relativos dentro del paquete src/
from core.process import PCB, ExitReason, ProcessState
from core.scheduler import Scheduler, SchedulingAlgorithm
from core.resource import ResourcePool
from ipc.semaphore import ProducerConsumerDemo
from ui.logger import EventLogger


# ─────────────────────────────────────────────
# Constantes visuales
# ─────────────────────────────────────────────

_RESET   = "\033[0m"
_BOLD    = "\033[1m"
_CYAN    = "\033[96m"
_GREEN   = "\033[92m"
_YELLOW  = "\033[93m"
_RED     = "\033[91m"
_MAGENTA = "\033[95m"
_BLUE    = "\033[94m"
_DIM     = "\033[2m"

# Nombres de procesos ficticios para demo
_SAMPLE_NAMES = [
    "bash", "python3", "vim", "gcc", "ls", "cat", "grep",
    "nginx", "postgres", "redis", "curl", "ssh", "top", "htop",
    "ffmpeg", "git", "make", "tar", "awk", "sed",
]


def _color(text: str, code: str) -> str:
    return f"{code}{text}{_RESET}"


def _header(title: str, width: int = 50) -> str:
    line = "═" * width
    return (
        f"\n{_BOLD}{_CYAN}╔{line}╗\n"
        f"║  {title.center(width - 2)}  ║\n"
        f"╚{line}╝{_RESET}"
    )


def _separator(width: int = 52) -> str:
    return _color("─" * width, _DIM)


# ─────────────────────────────────────────────
# Clase CLI
# ─────────────────────────────────────────────

class CLI:
    """
    Interfaz de línea de comandos para el Simulador de Gestor de Procesos.

    Se instancia con los objetos de negocio ya creados (inyección de
    dependencias) para facilitar las pruebas unitarias.

    Args:
        scheduler     : Instancia del planificador.
        resource_pool : Pool de recursos del sistema.
        logger        : Logger de eventos.
    """

    def __init__(
        self,
        scheduler: Scheduler,
        resource_pool: ResourcePool,
        logger: EventLogger,
    ) -> None:
        self.scheduler = scheduler
        self.resource_pool = resource_pool
        self.logger = logger
        self._running = True

    # ------------------------------------------------------------------
    # Bucle principal
    # ------------------------------------------------------------------

    def run(self) -> None:
        """Inicia el bucle interactivo principal."""
        self._print_welcome()
        while self._running:
            self._print_menu()
            choice = self._prompt("Selecciona una opción")
            self._dispatch(choice.strip())

    def _dispatch(self, choice: str) -> None:
        """Enruta la opción ingresada al manejador correspondiente."""
        handlers = {
            "1": self._menu_create_process,
            "2": self._menu_list_processes,
            "3": self._menu_terminate_process,
            "4": self._menu_view_resources,
            "5": self._menu_view_log,
            "6": self._menu_change_algorithm,
            "7": self._menu_step_scheduler,
            "8": self._menu_producer_consumer,
            "9": self._menu_toggle_mode,
            "0": self._menu_exit,
        }
        fn = handlers.get(choice)
        if fn:
            fn()
        else:
            print(_color(f"  ⚠  Opción '{choice}' no válida.", _YELLOW))

    # ------------------------------------------------------------------
    # [1] Crear proceso
    # ------------------------------------------------------------------

    def _menu_create_process(self) -> None:
        print(_header("CREAR PROCESO", 48))

        name = self._prompt(
            "Nombre del proceso [Enter = aleatorio]"
        ).strip() or random.choice(_SAMPLE_NAMES)

        burst_str = self._prompt("Tiempo de ráfaga en ms [Enter = 10]").strip()
        burst = int(burst_str) if burst_str.isdigit() else 10

        priority_str = self._prompt("Prioridad 0-99 [Enter = 50]").strip()
        priority = int(priority_str) if priority_str.isdigit() else 50

        mem_str = self._prompt("Memoria en MB [Enter = 256]").strip()
        mem_mb = int(mem_str) if mem_str.isdigit() else 256

        pcb = PCB(name=name, burst_time=burst, priority=priority, memory_mb=mem_mb)
        self.scheduler.add_process(pcb)
        msg = (
            f"Proceso creado: PID={pcb.pid}, nombre='{name}', "
            f"burst={burst}ms, prioridad={priority}, mem={mem_mb}MB"
        )
        self.logger.info(msg)

        mode_hint = ""
        if not self.scheduler.auto_dispatch:
            mode_hint = _color(
                f"\n  💡 El proceso está en READY. Usa [7] para ejecutarlo.",
                _YELLOW
            )

        print(_color(f"\n  ✔  {msg}", _GREEN))
        if mode_hint:
            print(mode_hint)

    # ------------------------------------------------------------------
    # [2] Listar procesos
    # ------------------------------------------------------------------

    def _menu_list_processes(self) -> None:
        print(_header("LISTADO DE PROCESOS", 48))
        processes = self.scheduler.get_all()

        if not processes:
            print(_color("  (No hay procesos registrados)", _DIM))
            return

        # Cabecera de tabla
        print(
            _color(
                f"  {'PID':>4}  {'NOMBRE':<12}  {'ESTADO':<12}  "
                f"{'PRIORIDAD':>9}  {'BURST':>8}  {'REST.':>6}  {'MEM (MB)':>8}",
                _BOLD,
            )
        )
        print(_separator())

        state_colors = {
            "NEW":        _BLUE,
            "READY":      _CYAN,
            "RUNNING":    _GREEN,
            "WAITING":    _YELLOW,
            "TERMINATED": _DIM,
        }

        state_icons = {
            "NEW":        "🆕",
            "READY":      "⏳",
            "RUNNING":    "▶️ ",
            "WAITING":    "⏸️ ",
            "TERMINATED": "✅",
        }

        for p in sorted(processes, key=lambda x: x.pid):
            sc = state_colors.get(p.state.name, _RESET)
            icon = state_icons.get(p.state.name, "  ")
            exit_info = (
                f"  [{p.exit_reason.name}]" if p.exit_reason else ""
            )
            print(
                f"  {_color(str(p.pid), _BOLD):>4}  "
                f"{p.name:<12}  "
                f"{icon} {_color(p.state.name, sc):<12}  "
                f"{p.priority:>9}  "
                f"{p.burst_time:>6}ms  "
                f"{p.remaining_time:>4}ms  "
                f"{p.memory_mb:>7}MB"
                f"{_color(exit_info, _DIM)}"
            )

        print(_separator())
        active = len(self.scheduler.get_active())
        ready  = len(self.scheduler.get_ready())
        print(
            _color(
                f"  Total: {len(processes)} proceso(s) | "
                f"En cola READY: {ready} | "
                f"Activos: {active} | "
                f"Terminados: {len(processes) - active}",
                _DIM,
            )
        )

    # ------------------------------------------------------------------
    # [3] Terminar proceso
    # ------------------------------------------------------------------

    def _menu_terminate_process(self) -> None:
        print(_header("TERMINAR PROCESO", 48))

        # Mostrar procesos activos como referencia
        active = self.scheduler.get_active()
        if not active:
            print(_color("  (No hay procesos activos)", _DIM))
            return

        print(_color("  Procesos activos:", _BOLD))
        for p in sorted(active, key=lambda x: x.pid):
            print(f"    PID {_color(str(p.pid), _BOLD)} — {p.name} [{p.state.name}]")

        pid_str = self._prompt("Ingresa el PID a terminar").strip()

        if not pid_str.isdigit():
            print(_color("  ✗  PID inválido.", _RED))
            return

        pid = int(pid_str)
        success = self.scheduler.terminate_process(pid, ExitReason.USER_KILL)

        if success:
            msg = f"Proceso PID {pid} terminado por el usuario."
            self.logger.info(msg)
            print(_color(f"\n  ✔  {msg}", _GREEN))
        else:
            msg = f"No se encontró un proceso activo con PID {pid}."
            print(_color(f"\n  ✗  {msg}", _RED))

    # ------------------------------------------------------------------
    # [4] Ver recursos
    # ------------------------------------------------------------------

    def _menu_view_resources(self) -> None:
        print(_header("ESTADO DE RECURSOS", 48))
        snap = self.resource_pool.snapshot()

        # CPU
        cpu_bar = self._bar(snap.cpu_used, snap.cpu_total, width=20)
        print(
            f"\n  CPU : {cpu_bar}  "
            f"{_color(str(snap.cpu_used), _GREEN)}/{snap.cpu_total} núcleos  "
            f"({snap.cpu_pct:.1f}% utilización)"
        )

        # Memoria
        mem_bar = self._bar(snap.mem_used_mb, snap.mem_total_mb, width=20)
        print(
            f"  RAM : {mem_bar}  "
            f"{_color(str(snap.mem_used_mb), _GREEN)}/{snap.mem_total_mb} MB  "
            f"({snap.mem_pct:.1f}% utilización)"
        )

        # Scheduler info
        running = self.scheduler.running
        mode = _color("AUTOMÁTICO 🤖", _GREEN) if self.scheduler.auto_dispatch else _color("MANUAL (paso a paso) 🕹️", _CYAN)
        print(f"\n  Algoritmo activo : {_color(self.scheduler.algorithm.value, _CYAN)}")
        print(f"  Quantum (RR)     : {_color(str(self.scheduler.quantum_ms) + ' ms', _CYAN)}")
        print(f"  Modo despacho    : {mode}")
        print(f"  Cola de listos   : {_color(str(len(self.scheduler.ready_queue)) + ' proceso(s)', _CYAN)}")
        if running:
            print(f"  En CPU ahora     : {_color(f'PID {running.pid} ({running.name})', _GREEN)}")
        else:
            print(f"  En CPU ahora     : {_color('— CPU libre —', _DIM)}")

    # ------------------------------------------------------------------
    # [5] Ver log de eventos
    # ------------------------------------------------------------------

    def _menu_view_log(self) -> None:
        print(_header("LOG DE EVENTOS", 48))
        n_str = self._prompt("¿Cuántas entradas mostrar? [Enter = 20]").strip()
        n = int(n_str) if n_str.isdigit() else 20

        entries = self.logger.get_entries(last_n=n)
        if not entries:
            print(_color("  (El log está vacío)", _DIM))
            return

        for entry in entries:
            level_color = {
                "INFO ": _CYAN,
                "WARN ": _YELLOW,
                "ERROR": _RED,
            }.get(entry.level.value, _RESET)

            ts = time.strftime("%H:%M:%S", time.localtime(entry.timestamp))
            print(
                f"  {_color(ts, _DIM)}  "
                f"{_color(entry.level.value, level_color)}  "
                f"{entry.message}"
            )

        print(_color(f"\n  Mostrando {len(entries)} de {self.logger.count} entradas.", _DIM))

    # ------------------------------------------------------------------
    # [6] Cambiar algoritmo
    # ------------------------------------------------------------------

    def _menu_change_algorithm(self) -> None:
        print(_header("CAMBIAR ALGORITMO", 48))
        options = list(SchedulingAlgorithm)
        descriptions = {
            SchedulingAlgorithm.FCFS:     "First-Come, First-Served (no expulsivo)",
            SchedulingAlgorithm.SJF:      "Shortest Job First (no expulsivo)",
            SchedulingAlgorithm.RR:       "Round Robin (expulsivo, quantum configurable)",
            SchedulingAlgorithm.PRIORITY: "Por prioridad (0 = máxima prioridad)",
        }
        for i, alg in enumerate(options, 1):
            marker = _color("►", _GREEN) if alg == self.scheduler.algorithm else " "
            desc = descriptions.get(alg, "")
            print(f"  [{i}] {marker} {_color(alg.value, _BOLD)}  {_color(desc, _DIM)}")

        choice = self._prompt("Selecciona el algoritmo").strip()
        if choice.isdigit() and 1 <= int(choice) <= len(options):
            new_alg = options[int(choice) - 1]
            self.scheduler.change_algorithm(new_alg)
            msg = f"Algoritmo cambiado a {new_alg.value}"
            self.logger.info(msg)
            print(_color(f"\n  ✔  {msg}", _GREEN))

            if new_alg == SchedulingAlgorithm.RR:
                q_str = self._prompt(
                    f"Quantum en ms [Enter = {self.scheduler.quantum_ms}]"
                ).strip()
                if q_str.isdigit() and int(q_str) > 0:
                    self.scheduler.quantum_ms = int(q_str)
                    self.logger.info(f"Quantum RR ajustado a {q_str} ms")
                    print(_color(f"  ✔  Quantum ajustado a {q_str} ms", _GREEN))
        else:
            print(_color("  ✗  Selección inválida.", _RED))

    # ------------------------------------------------------------------
    # [7] Avanzar planificador (step manual)
    # ------------------------------------------------------------------

    def _menu_step_scheduler(self) -> None:
        print(_header("AVANZAR PLANIFICADOR", 48))
        ready = self.scheduler.get_ready()

        if self.scheduler.is_busy:
            running = self.scheduler.running
            print(
                _color(
                    f"  ⏳ CPU ocupada ejecutando PID {running.pid} '{running.name}'\n"
                    f"     (restante: {running.remaining_time}ms)",
                    _YELLOW,
                )
            )
            print(_color("  Espera a que termine antes de despachar otro proceso.", _DIM))
            return

        if not ready:
            print(_color("  ℹ  No hay procesos en la cola de listos.", _DIM))
            return

        # Mostrar qué proceso se va a seleccionar
        alg = self.scheduler.algorithm
        print(_color(f"  Algoritmo activo: {alg.value}", _DIM))
        print(_color("  Procesos en cola READY:", _BOLD))
        for p in sorted(ready, key=lambda x: x.pid):
            print(
                f"    PID {_color(str(p.pid), _BOLD)} — {p.name} "
                f"| burst={p.burst_time}ms rest={p.remaining_time}ms "
                f"| prioridad={p.priority}"
            )

        dispatched = self.scheduler.step()
        if dispatched:
            running = self.scheduler.running
            if running:
                msg = (
                    f"Despachado PID {running.pid} '{running.name}' → RUNNING "
                    f"(burst restante={running.remaining_time}ms)"
                )
                self.logger.info(msg)
                print(_color(f"\n  ✔  {msg}", _GREEN))
                print(
                    _color(
                        f"\n  ℹ  El proceso terminará automáticamente al completar su burst.\n"
                        f"     Vuelve a [7] después o usa [2] para ver el estado.",
                        _DIM,
                    )
                )
            else:
                # Ya terminó (burst muy pequeño)
                print(_color("\n  ✔  Proceso despachado y completado.", _GREEN))

    # ------------------------------------------------------------------
    # [8] Demo Productor-Consumidor
    # ------------------------------------------------------------------

    def _menu_producer_consumer(self) -> None:
        print(_header("DEMO PRODUCTOR-CONSUMIDOR", 48))
        print(
            _color(
                "  Esta demo ejecuta la sincronización Productor-Consumidor\n"
                "  usando threading.Semaphore y threading.Condition.\n",
                _DIM,
            )
        )

        buf_str = self._prompt("Tamaño del buffer [Enter = 5]").strip()
        buf_size = int(buf_str) if buf_str.isdigit() and int(buf_str) > 0 else 5

        np_str = self._prompt("Número de productores [Enter = 2]").strip()
        n_prod = int(np_str) if np_str.isdigit() and int(np_str) > 0 else 2

        nc_str = self._prompt("Número de consumidores [Enter = 2]").strip()
        n_cons = int(nc_str) if nc_str.isdigit() and int(nc_str) > 0 else 2

        ni_str = self._prompt("Ítems por productor [Enter = 6]").strip()
        n_items = int(ni_str) if ni_str.isdigit() and int(ni_str) > 0 else 6

        print(
            _color(
                f"\n  Iniciando: {n_prod} prod × {n_items} ítems → "
                f"buffer({buf_size}) → {n_cons} cons\n",
                _CYAN,
            )
        )

        def on_event(msg: str) -> None:
            self.logger.info(msg)
            print(f"  {_color('▶', _MAGENTA)} {msg}")

        demo = ProducerConsumerDemo(
            buffer_size=buf_size,
            n_producers=n_prod,
            n_consumers=n_cons,
            n_items=n_items,
            on_event=on_event,
            delay_ms=400,
        )

        # Ejecutar en hilo separado para no bloquear la terminal principal
        t = threading.Thread(target=demo.run, kwargs={"blocking": True}, daemon=True)
        t.start()
        t.join()  # Esperamos a que termine para mostrar el resumen

        stats = demo.stats
        print(
            _color(
                f"\n  ─── Resumen ───────────────────────────────\n"
                f"  Producidos : {stats['produced']}\n"
                f"  Consumidos : {stats['consumed']}\n"
                f"  Buffer     : {stats['buffer_size']}\n",
                _GREEN,
            )
        )

    # ------------------------------------------------------------------
    # [9] Alternar modo auto/manual
    # ------------------------------------------------------------------

    def _menu_toggle_mode(self) -> None:
        print(_header("MODO DE DESPACHO", 48))
        current = self.scheduler.auto_dispatch
        print(
            _color(
                f"  Modo actual: {'AUTOMÁTICO 🤖' if current else 'MANUAL (paso a paso) 🕹️'}\n",
                _DIM,
            )
        )
        print("  MANUAL   → Los procesos esperan en READY hasta que uses [7]")
        print("  AUTO     → El planificador despacha automáticamente al crear un proceso\n")

        new_mode = self.scheduler.toggle_auto_dispatch()
        mode_str = "AUTOMÁTICO 🤖" if new_mode else "MANUAL (paso a paso) 🕹️"
        msg = f"Modo de despacho cambiado a {mode_str}"
        self.logger.info(msg)
        print(_color(f"\n  ✔  {msg}", _GREEN))

        # Si cambiamos a automático y hay procesos en cola, los despachamos
        if new_mode and self.scheduler.get_ready() and not self.scheduler.is_busy:
            print(_color("  ▶  Despachando procesos pendientes en cola...", _CYAN))
            self.scheduler.step()

    # ------------------------------------------------------------------
    # [0] Salir
    # ------------------------------------------------------------------

    def _menu_exit(self) -> None:
        print(_color("\n  Cerrando simulador. ¡Hasta luego!\n", _CYAN))
        self.logger.close()
        self._running = False

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _print_welcome(self) -> None:
        print(_header("SIMULADOR DE GESTOR DE PROCESOS", 48))
        print(_color("  Materia: Sistemas Operativos", _DIM))
        print(_color("  Autor  : David Alberto\n", _DIM))
        print(_color("  💡 Modo inicial: MANUAL (paso a paso)", _YELLOW))
        print(_color("     → Crea procesos con [1] y usa [7] para ejecutarlos.", _DIM))
        print(_color("     → Cambia a modo automático con [9].\n", _DIM))

    def _print_menu(self) -> None:
        active = len(self.scheduler.get_active())
        ready  = len(self.scheduler.get_ready())
        snap = self.resource_pool.snapshot()
        mode_label = "AUTO🤖" if self.scheduler.auto_dispatch else "MANUAL🕹️"
        running = self.scheduler.running

        print(f"\n{_separator()}")
        status_parts = [
            f"Algoritmo: {self.scheduler.algorithm.value}",
            f"Modo: {mode_label}",
            f"READY: {ready}",
            f"CPU: {snap.cpu_pct:.0f}%",
            f"RAM: {snap.mem_used_mb}/{snap.mem_total_mb}MB",
        ]
        if running:
            status_parts.append(f"→ Corriendo PID {running.pid}")
        print(_color("  " + "  |  ".join(status_parts), _DIM))
        print(_separator())

        menu_items = [
            ("1", "Crear proceso"),
            ("2", "Listar procesos"),
            ("3", "Terminar proceso"),
            ("4", "Ver recursos"),
            ("5", "Ver log de eventos"),
            ("6", "Cambiar algoritmo de planificación"),
            ("7", f"Avanzar planificador  {_color('(ejecuta 1 proceso de la cola)', _DIM)}"),
            ("8", "Ejecutar demo Productor-Consumidor"),
            ("9", f"Modo: {'AUTO → MANUAL' if self.scheduler.auto_dispatch else 'MANUAL → AUTO'}"),
            ("0", "Salir"),
        ]
        for key, desc in menu_items:
            if key == "0":
                color = _RED
            elif key == "7" and ready > 0 and not self.scheduler.is_busy:
                color = _GREEN  # Destacar cuando hay procesos listos para ejecutar
            else:
                color = _CYAN
            print(f"  {_color(f'[{key}]', color)} {desc}")

    def _prompt(self, msg: str) -> str:
        try:
            return input(f"\n  {_color('▶', _CYAN)} {msg}: ")
        except (EOFError, KeyboardInterrupt):
            print()
            return "0"

    @staticmethod
    def _bar(used: int, total: int, width: int = 20) -> str:
        if total == 0:
            filled = 0
        else:
            filled = int((used / total) * width)
        empty = width - filled
        pct = (used / total * 100) if total else 0
        color = _GREEN if pct < 70 else (_YELLOW if pct < 90 else _RED)
        bar = f"{color}{'█' * filled}{_DIM}{'░' * empty}{_RESET}"
        return f"[{bar}]"
