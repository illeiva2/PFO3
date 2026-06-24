"""
PFO 3: Cliente de consola sobre sockets.
Se conecta al servidor de tareas, manda una tarea (crear / listar / completar)
y muestra la respuesta. El protocolo es simple: un JSON por línea para ir,
y un JSON por línea para volver.

Iván Luis Leiva - 3°B - Programación sobre Redes - IFTS N°29
"""

import socket
import json

HOST = "localhost"
PUERTO = 6000


def enviar(sock, archivo_lectura, tarea):
    """Manda una tarea (dict) y devuelve la respuesta del servidor (dict)."""
    sock.sendall((json.dumps(tarea) + "\n").encode("utf-8"))
    linea = archivo_lectura.readline()
    if not linea:
        raise ConnectionError("El servidor cerró la conexión")
    return json.loads(linea)


# ---------- ACCIONES DEL MENÚ ----------

def crear(sock, archivo):
    usuario = input("Usuario: ").strip()
    descripcion = input("Descripción de la tarea: ").strip()
    resp = enviar(sock, archivo, {
        "accion": "crear",
        "usuario": usuario,
        "descripcion": descripcion,
    })
    mostrar(resp)


def listar(sock, archivo):
    usuario = input("Usuario (Enter = ver todas): ").strip()
    tarea = {"accion": "listar"}
    if usuario:
        tarea["usuario"] = usuario
    resp = enviar(sock, archivo, tarea)

    if resp.get("ok") and resp.get("tareas"):
        print(f"\n{resp['total']} tarea(s):")
        for t in resp["tareas"]:
            print(f"  #{t['id']} [{t['estado']}] {t['usuario']}: {t['descripcion']}")
        print()
    elif resp.get("ok"):
        print("\nNo hay tareas todavía.\n")
    else:
        mostrar(resp)


def completar(sock, archivo):
    id_tarea = input("ID de la tarea a completar: ").strip()
    if not id_tarea.isdigit():
        print("Tenés que poner un número.\n")
        return
    resp = enviar(sock, archivo, {"accion": "completar", "id": int(id_tarea)})
    mostrar(resp)


def mostrar(resp):
    """Imprime el mensaje o el error que vino del servidor."""
    if resp.get("ok"):
        print(f"\nOK: {resp.get('mensaje', 'listo')}\n")
    else:
        print(f"\nError: {resp.get('error', 'algo salió mal')}\n")


# ---------- MENÚ ----------

def menu(sock, archivo):
    while True:
        print("=" * 40)
        print(" CLIENTE DISTRIBUIDO - Gestión de Tareas")
        print("=" * 40)
        print("1. Crear tarea")
        print("2. Listar tareas")
        print("3. Completar tarea")
        print("4. Salir")
        opcion = input("Elegí una opción: ").strip()

        if opcion == "1":
            crear(sock, archivo)
        elif opcion == "2":
            listar(sock, archivo)
        elif opcion == "3":
            completar(sock, archivo)
        elif opcion == "4":
            print("Chau!")
            break
        else:
            print("Opción no válida.\n")


if __name__ == "__main__":
    try:
        with socket.create_connection((HOST, PUERTO)) as sock:
            # makefile para leer las respuestas cómodo, línea por línea
            archivo = sock.makefile("r", encoding="utf-8")
            menu(sock, archivo)
    except ConnectionRefusedError:
        print("\nError: no se pudo conectar al servidor.")
        print("Asegurate de tener corriendo 'python servidor_distribuido.py' en otra terminal.")
