# 🖥️ Simulador de Gestor de Procesos

## Breve Descripción

Simulador educativo que modela la gestión de procesos, planificación de CPU y comunicación entre procesos en un sistema operativo. Implementa algoritmos clásicos de planificación, IPC y un menú interactivo para experimentación.

---

## 📚 Información del Curso

- **Materia:** Sistemas Operativos
- **Institución:** Universidad Autónoma de Tamaulipas (UAT)
- **Semestre:** 2026-1
- **Profesor:** Dante Adolfo Muñoz Quintero

---

## 👥 Integrantes del Equipo

- **David Alberto García Amaro**
- **Jesús Antonio Beltrán Martínez**
- **Oliver Israel Falcón Solano**
- **Pedro Olvera Ochoa**

---

## 🔗 Enlace al Proyecto

[Repositorio en GitHub](https://github.com/RTash22/simulador-gestor-procesos)

---

## 🎯 Características Principales

| Módulo            | Funcionalidad                                                                                 |
|-------------------|----------------------------------------------------------------------------------------------|
| `core.process`    | PCB con PID autoincremental, estados (`NEW→READY→RUNNING→WAITING→TERMINATED`) y validaciones |
| `core.scheduler`  | Algoritmos FCFS, SJF, Round Robin (quantum configurable) y Prioridades                       |
| `core.resource`   | Pool de CPU (1 núcleo) y Memoria (4096 MB)                                                   |
| `ipc.channel`     | Canal de mensajes thread-safe basado en `queue.Queue`                                         |
| `ipc.semaphore`   | Productor-Consumidor con `threading.Semaphore` y `threading.Condition`                       |
| `ui.cli`          | Menú interactivo en consola con 7 opciones                                                   |
| `ui.logger`       | Logger thread-safe con timestamp en cada evento                                              |

---

## 📁 Estructura del Repositorio

```
simulador-gestor-procesos/
├── requirements.txt
├── README.md
└── src/
    ├── main.py
    ├── core/
    │   ├── __init__.py
    │   ├── process.py
    │   ├── scheduler.py
    │   └── resource.py
    ├── ipc/
    │   ├── __init__.py
    │   ├── channel.py
    │   └── semaphore.py
    └── ui/
        ├── __init__.py
        ├── cli.py
        └── logger.py
```

---

## 🚀 Ejecución

```bash
# Clonar el repositorio
git clone https://github.com/RTash22/simulador-gestor-procesos.git
cd simulador-gestor-procesos

# Ejecutar el simulador (Python 3.8+ requerido)
python src/main.py
```

---

## 🖱️ Menú Principal

```
╔══════════════════════════════════════════╗
║    SIMULADOR DE GESTOR DE PROCESOS      ║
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

- Seguridad de hilos: Logger y PID usan `threading.Lock` para evitar condiciones de carrera.
- Validación de estados: El método `PCB.transition()` rechaza transiciones ilegales.
- Round Robin: Implementado con `collections.deque` (rotación O(1)).
- Productor-Consumidor: Sincronización con `threading.Semaphore` y `threading.Condition`.

---

## 📜 Licencia

Este proyecto es para fines educativos.
