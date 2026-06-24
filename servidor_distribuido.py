"""
PFO 3: Rediseño como Sistema Distribuido (Cliente-Servidor)
Servidor de tareas sobre sockets TCP.

La idea es la misma gestión de tareas del PFO 2, pero ahora el servidor no
procesa todo de una: recibe la tarea por socket, la mete en una cola interna
y la reparten varios hilos "worker". Esa cola hace de RabbitMQ en chiquito
(ver el diagrama del README). La persistencia sigue en SQLite, que en un
escenario de producción se reemplazaría por PostgreSQL.

Iván Luis Leiva - 3°B - Programación sobre Redes - IFTS N°29
"""

import socket
import threading
import queue
import json
import sqlite3
from datetime import datetime

# ---------- CONFIGURACIÓN ----------

HOST = "0.0.0.0"
PUERTO = 6000
NUM_WORKERS = 4          # cuántos hilos van a procesar tareas en paralelo
DB_FILE = "tareas_distribuido.db"

# Cola compartida: acá caen las tareas que llegan por socket y los workers
# las van sacando. En el diagrama esto es la "cola de mensajes" (RabbitMQ).
cola_tareas = queue.Queue()


def log(texto):
    """Imprime con la hora, así en las capturas se ve el orden de las cosas."""
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {texto}")


# ---------- BASE DE DATOS ----------

def conectar_db():
    # check_same_thread=False porque la tocan varios workers (cada uno su hilo)
    return sqlite3.connect(DB_FILE, check_same_thread=False)


# Un solo candado para no pisar la base entre hilos. SQLite no se lleva
# del todo bien con escrituras simultáneas, así que serializamos el acceso.
lock_db = threading.Lock()


def inicializar_db():
    """Crea la tabla de tareas si todavía no está."""
    with conectar_db() as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS tareas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                usuario TEXT NOT NULL,
                descripcion TEXT NOT NULL,
                estado TEXT NOT NULL DEFAULT 'pendiente',
                creada TEXT NOT NULL
            )
        ''')
        conn.commit()


# ---------- LÓGICA DE LAS TAREAS ----------
# Cada función devuelve un dict que después se manda tal cual al cliente.

def crear_tarea(datos):
    usuario = datos.get("usuario")
    descripcion = datos.get("descripcion")
    if not usuario or not descripcion:
        return {"ok": False, "error": "Faltan 'usuario' o 'descripcion'"}

    with lock_db, conectar_db() as conn:
        cur = conn.execute(
            "INSERT INTO tareas (usuario, descripcion, estado, creada) VALUES (?, ?, 'pendiente', ?)",
            (usuario, descripcion, datetime.now().isoformat(timespec="seconds"))
        )
        conn.commit()
        nuevo_id = cur.lastrowid
    return {"ok": True, "mensaje": f"Tarea #{nuevo_id} creada", "id": nuevo_id}


def listar_tareas(datos):
    usuario = datos.get("usuario")
    with lock_db, conectar_db() as conn:
        if usuario:
            filas = conn.execute(
                "SELECT id, usuario, descripcion, estado, creada FROM tareas WHERE usuario = ? ORDER BY id",
                (usuario,)
            ).fetchall()
        else:
            # si no manda usuario, devolvemos todas (vista de admin)
            filas = conn.execute(
                "SELECT id, usuario, descripcion, estado, creada FROM tareas ORDER BY id"
            ).fetchall()

    tareas = [
        {"id": f[0], "usuario": f[1], "descripcion": f[2], "estado": f[3], "creada": f[4]}
        for f in filas
    ]
    return {"ok": True, "tareas": tareas, "total": len(tareas)}


def completar_tarea(datos):
    id_tarea = datos.get("id")
    if id_tarea is None:
        return {"ok": False, "error": "Falta el 'id' de la tarea"}

    with lock_db, conectar_db() as conn:
        cur = conn.execute(
            "UPDATE tareas SET estado = 'completada' WHERE id = ?",
            (id_tarea,)
        )
        conn.commit()
        if cur.rowcount == 0:
            return {"ok": False, "error": f"No existe la tarea #{id_tarea}"}
    return {"ok": True, "mensaje": f"Tarea #{id_tarea} marcada como completada"}


# Diccionario que mapea la acción pedida con la función que la resuelve.
# Me gustó más esto que un if/elif gigante.
ACCIONES = {
    "crear": crear_tarea,
    "listar": listar_tareas,
    "completar": completar_tarea,
}


def procesar(tarea):
    """Decide qué hacer según la 'accion' que vino en la tarea."""
    accion = tarea.get("accion")
    funcion = ACCIONES.get(accion)
    if funcion is None:
        return {"ok": False, "error": f"Acción desconocida: {accion}"}
    return funcion(tarea)


# ---------- WORKERS ----------

def worker(nombre):
    """
    Hilo que vive sacando tareas de la cola y procesándolas.
    Cuando termina, deja el resultado y avisa al hilo que atiende al cliente
    usando el Event que viene adentro de la tarea.
    """
    while True:
        item = cola_tareas.get()          # se queda esperando si no hay nada
        tarea = item["tarea"]
        log(f"{nombre} procesando: {tarea.get('accion')}")
        try:
            item["resultado"] = procesar(tarea)
        except Exception as e:
            item["resultado"] = {"ok": False, "error": str(e)}
        finally:
            item["listo"].set()           # avisamos que terminamos
            cola_tareas.task_done()


# ---------- ATENCIÓN DE CLIENTES (SOCKETS) ----------

def manejar_cliente(conexion, direccion):
    """
    Atiende a un cliente. Lee tareas (una por línea, en JSON), las manda a la
    cola y le devuelve el resultado por el mismo socket.
    """
    log(f"Conectado {direccion}")
    archivo = conexion.makefile("r", encoding="utf-8")  # cómodo para leer por líneas
    try:
        for linea in archivo:
            linea = linea.strip()
            if not linea:
                continue
            try:
                tarea = json.loads(linea)
            except json.JSONDecodeError:
                respuesta = {"ok": False, "error": "JSON inválido"}
                conexion.sendall((json.dumps(respuesta) + "\n").encode("utf-8"))
                continue

            # Envolvemos la tarea con un Event para esperar a que el worker termine
            item = {"tarea": tarea, "resultado": None, "listo": threading.Event()}
            cola_tareas.put(item)
            item["listo"].wait()          # bloquea hasta que un worker la resuelva

            conexion.sendall((json.dumps(item["resultado"]) + "\n").encode("utf-8"))
    except ConnectionResetError:
        log(f"{direccion} cortó la conexión de golpe")
    finally:
        conexion.close()
        log(f"Desconectado {direccion}")


def main():
    inicializar_db()

    # Arrancamos el pool de workers (hilos daemon: mueren con el programa)
    for i in range(NUM_WORKERS):
        threading.Thread(target=worker, args=(f"worker-{i+1}",), daemon=True).start()
    log(f"{NUM_WORKERS} workers listos")

    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.bind((HOST, PUERTO))
    servidor.listen()
    log(f"Servidor escuchando en {HOST}:{PUERTO}")

    try:
        while True:
            conexion, direccion = servidor.accept()
            # un hilo por cliente, así varios pueden mandar tareas a la vez
            threading.Thread(
                target=manejar_cliente, args=(conexion, direccion), daemon=True
            ).start()
    except KeyboardInterrupt:
        print()  # salto de línea para que el ^C no quede pegado
        log("Cerrando servidor (Ctrl+C). Chau!")
    finally:
        servidor.close()


if __name__ == "__main__":
    main()
