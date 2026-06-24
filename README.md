# PFO 3: Rediseño como Sistema Distribuido (Cliente-Servidor)

**Materia:** Programación sobre Redes
**Instituto:** IFTS N°29 — Tecnicatura Superior en Desarrollo de Software
**Cuatrimestre:** 1° C 2026

---

## De qué va

Este trabajo continúa la gestión de tareas del PFO 2, pero rearmada como un
sistema distribuido. La diferencia principal es que ahora la comunicación no
pasa por HTTP/Flask sino directamente por **sockets TCP**, y el servidor no
resuelve cada pedido al toque: lo deja en una **cola** y un **pool de hilos
worker** lo va procesando. Así el servidor puede atender varios clientes a la
vez sin trabarse.

Sobre la consigna conviene aclarar algo: el enunciado pide un diagrama con
balanceador (Nginx), cola RabbitMQ y almacenamiento PostgreSQL + S3. Eso es el
diseño "de producción" y está en el diagrama de abajo. El **código entregable**
es un prototipo que corre con sólo Python y representa esas mismas piezas en
chiquito: la cola de mensajes es una `queue.Queue` en memoria y el
almacenamiento sigue siendo SQLite (como en el PFO 2). En la última sección
explico cómo mapea una cosa con la otra.

---

## Diagrama del sistema

![Diagrama de la arquitectura](diagrama.png)

Por si la imagen no carga, la misma idea en Mermaid:

```mermaid
flowchart TB
    subgraph Clientes
        movil[App móvil]
        web[Cliente web]
        consola[Cliente de consola]
    end

    lb{{Balanceador de carga\nNginx / HAProxy}}

    subgraph Workers[Servidores worker - cada uno con pool de hilos]
        w1[Worker 1]
        w2[Worker 2]
        w3[Worker N]
    end

    cola[(Cola de mensajes\nRabbitMQ)]
    pg[(PostgreSQL)]
    s3[(S3)]

    movil & web & consola -- socket TCP --> lb
    lb -- reparte tareas --> w1 & w2 & w3
    w1 & w2 & w3 <-- publican / consumen --> cola
    w1 & w2 & w3 -- leen / escriben --> pg
    w3 --> s3
```

---

## Estructura del proyecto

```
pfo2/   (mismo repo, ahora con el PFO 3 adentro)
├── servidor_distribuido.py   # servidor de sockets + cola + pool de hilos
├── cliente_distribuido.py    # cliente de consola
├── diagrama.png              # diagrama de la arquitectura
├── diagrama.dot              # fuente del diagrama (graphviz)
├── requirements.txt
└── README.md
```

La base `tareas_distribuido.db` se crea sola la primera vez que arranca el servidor.

---

## Cómo correr el prototipo

No hay que instalar nada (es todo librería estándar). Hacen falta dos terminales.

**Terminal 1 — servidor:**

```bash
python servidor_distribuido.py
```

Queda escuchando en `localhost:6000` y arranca 4 workers.

**Terminal 2 — cliente:**

```bash
python cliente_distribuido.py
```

Y aparece el menú para crear, listar y completar tareas. Para ver el reparto
entre workers de verdad conviene abrir varios clientes a la vez.

---

## Cómo se comunican (protocolo)

Es bien simple: **un JSON por línea** en cada sentido (delimitado por `\n`).
El cliente manda una tarea y el servidor le devuelve una respuesta.

| Acción      | Lo que manda el cliente                                  | Respuesta |
| ----------- | -------------------------------------------------------- | --------- |
| `crear`     | `{"accion":"crear","usuario":"ivan","descripcion":"..."}`| `{"ok":true,"mensaje":"Tarea #1 creada","id":1}` |
| `listar`    | `{"accion":"listar","usuario":"ivan"}` (usuario opcional)| `{"ok":true,"tareas":[...],"total":N}` |
| `completar` | `{"accion":"completar","id":1}`                          | `{"ok":true,"mensaje":"Tarea #1 marcada como completada"}` |

Si algo sale mal, la respuesta viene con `{"ok": false, "error": "..."}`.

---

## Qué pasa por dentro

1. El servidor abre un socket TCP y, por cada cliente que se conecta, larga un
   hilo que lo atiende (`manejar_cliente`).
2. Cuando llega una tarea, ese hilo **no** la resuelve: la envuelve con un
   `threading.Event` y la mete en la cola compartida (`cola_tareas`).
3. Los **workers** (4 hilos que arrancan al inicio) sacan tareas de la cola, las
   procesan contra la base y dejan el resultado.
4. El worker dispara el `Event` y el hilo que atiende al cliente, que estaba
   esperando, le manda la respuesta por el mismo socket.

Esa cola en el medio es justamente lo que en producción haría RabbitMQ:
desacopla "el que recibe" del "el que procesa".

---

## Preguntas conceptuales

### ¿Por qué sockets y no seguir con HTTP/Flask?

HTTP es cómodo pero agrega una capa (request/response, headers, etc.) que para
comunicación máquina a máquina a veces sobra. Con sockets TCP manejamos la
conexión nosotros, mantenemos una sesión abierta y mandamos mensajes en el
formato que se nos cante (acá, JSON por línea). Es más liviano y deja en claro
qué está pasando a nivel red, que es de lo que trata la materia.

### ¿Para qué sirve la cola de mensajes?

Para **desacoplar**. El servidor que recibe no tiene por qué ser el mismo que
procesa. Si entran muchas tareas juntas, se van apilando en la cola y los
workers las van tomando a su ritmo, sin perder ninguna. Además permite escalar:
si hace falta más capacidad, se suman workers que consumen de la misma cola.
RabbitMQ hace esto de forma robusta y entre máquinas distintas; en el prototipo
lo simulo con `queue.Queue`, que ya es thread-safe.

### ¿Por qué un pool de hilos en cada worker?

Porque buena parte del tiempo de una tarea se va esperando I/O (la base, la red).
Con varios hilos, mientras uno espera, otro avanza. Un pool fijo (en vez de crear
un hilo por tarea) evita que el server se quede sin recursos si llegan miles de
pedidos de golpe.

### ¿Cómo escalaría esto de verdad?

Poniendo varias instancias del servidor worker detrás del balanceador (Nginx /
HAProxy), todas consumiendo de la misma cola RabbitMQ, y moviendo la persistencia
a PostgreSQL (datos) + S3 (archivos), que son almacenamiento pensado para acceso
concurrente desde varias máquinas. El cliente ni se entera: le sigue pegando a
una sola dirección (la del balanceador).

---

## Del prototipo a producción (mapeo del diagrama)

| En el diagrama          | En este prototipo                          |
| ----------------------- | ------------------------------------------ |
| Balanceador Nginx/HAProxy | Un único `servidor_distribuido.py`        |
| Cola RabbitMQ           | `queue.Queue` en memoria                   |
| Servidores worker       | Pool de hilos dentro del mismo proceso     |
| PostgreSQL              | SQLite (`tareas_distribuido.db`)           |
| S3                      | (no implementado, sería para adjuntos)     |

El salto a la versión real es sobre todo de infraestructura: el reparto por
cola y el pool de workers ya están resueltos en el código.

---

## Autor

Iván Luis Leiva — 3°B — Programación sobre Redes — IFTS N°29
