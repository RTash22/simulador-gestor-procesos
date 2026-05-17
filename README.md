# 🖥️ Simulador de Gestor de Procesos

## Descripción

Simulador educativo de un sistema operativo que modela la gestión de procesos, planificación de CPU y comunicación entre procesos (IPC). Implementa los algoritmos de planificación clásicos **(FCFS, SJF, Round Robin y Prioridades)**, un pool de recursos compartidos y una demostración del problema **Productor-Consumidor** con sincronización mediante semáforos nativos de Python.

Cada proceso es representado por un **Bloque de Control de Proceso (PCB)** con su ciclo de vida completo y transiciones de estado validadas, tal como ocurre en un sistema operativo real.

---

## 🎯 Características Principales

| Módulo | Funcionalidad |
|---|---|
| `core.process` | PCB con PID autoincremental, estados (`NEW→READY→RUNNING→WAITING→TERMINATED`) y transiciones validadas |
| `core.scheduler` | Algoritmos FCFS, SJF, Round Robin (quantum configurable) y Prioridades |
| `core.resource` | Pool de CPU (1 núcleo) y Memoria (4096 MB) con detección de conflictos |
| `ipc.channel` | Canal de mensajes thread-safe basado en `queue.Queue` |
| `ipc.semaphore` | Problema Productor-Consumidor con `threading.Semaphore` y `threading.Condition` |
| `ui.cli` | Menú interactivo en consola con 7 opciones |
| `ui.logger` | Logger de eventos con timestamp, thread-safe |

---

## 📁 Estructura del Repositorio

```
simulador-gestor-procesos/
├── requirements.txt
├── README.md
└── src/
    ├── main.py                 ← Punto de entrada
    ├── core/
    │   ├── __init__.py
    │   ├── process.py          ← PCB, ProcessState, ExitReason
    │   ├── scheduler.py        ← FCFS, SJF, RR, Priority
    │   └── resource.py         ← Pool de CPU y Memoria
    ├── ipc/
    │   ├── __init__.py
    │   ├── channel.py          ← Paso de mensajes (queue.Queue)
    │   └── semaphore.py        ← Productor-Consumidor (Semaphore/Condition)
    └── ui/
        ├── __init__.py
        ├── cli.py              ← Menú interactivo (while True)
        └── logger.py           ← Registro thread-safe de eventos
```

---

## 🚀 Ejecución

```bash
# Clonar el repositorio
git clone https://github.com/usuario/simulador-gestor-procesos.git
cd simulador-gestor-procesos

# Ejecutar el simulador (Python 3.8+ requerido, sin dependencias externas)
python src/main.py
```

---

## 🖱️ Menú Principal

Al ejecutar el programa, se presenta el siguiente menú interactivo:

```
╔══════════════════════════════════════════╗
║    SIMULADOR DE GESTOR DE PROCESOS       ║
╚══════════════════════════════════════════╝
  [1] Crear proceso
  [2] Listar procesos
  [3] Terminar proceso
  [4] Ver recursos
  [5] Ver log de eventos
  [6] Cambiar algoritmo de planificación
  [7] Ejecutar demo Productor-Consumidor
  [0] Salir
```

---

## 📐 Decisiones de Diseño

- **Seguridad de hilos**: El logger usa `threading.Lock` para garantizar escrituras atómicas.
- **Validación de estados**: El método `PCB.transition()` rechaza transiciones ilegales con `InvalidTransitionError`.
- **PID atómico**: Generado con un `threading.Lock` global para evitar condiciones de carrera.
- **Round Robin**: La cola de listos usa `collections.deque` con rotación O(1).
- **Productor-Consumidor**: Buffer acotado sincronizado con `threading.Semaphore` (empty/full) y `threading.Condition`.

---

## 📚 Materia

**Sistemas Operativos**

## 👨‍💻 Autor

**David Alberto**
