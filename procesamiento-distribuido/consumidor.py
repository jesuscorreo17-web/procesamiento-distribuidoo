"""Consumidor: recibe solicitudes de RabbitMQ y las procesa de forma transaccional en PostgreSQL.

Por cada mensaje:
  1. Valida los datos.
  2. Si el UUID ya está registrado -> duplicado, no repite la operación (idempotencia).
  3. Consulta el curso y sus cupos (SELECT ... FOR UPDATE bloquea la fila durante la transacción).
  4. Con cupo   -> descuenta 1 cupo + registra la inscripción en UNA transacción -> COMMIT.
     Sin cupo   -> ROLLBACK (no cambia nada). Es un rechazo definitivo por regla de negocio.
  5. ACK manual después de gestionar la solicitud.
     Fallo técnico recuperable (BD caída) -> NACK con requeue: el mensaje vuelve a la cola.
"""
import json
import os
import time
import uuid

import pika
import psycopg2

PG = dict(
    host=os.getenv("PG_HOST", "localhost"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "universidad"),
    user=os.getenv("PG_USER", "admin_cursos"),
    password=os.getenv("PG_PASSWORD", "cursos123"),
)
RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")
RABBIT_PORT = int(os.getenv("RABBIT_PORT", "5672"))
RABBIT_USER = os.getenv("RABBIT_USER", "admin")
RABBIT_PASS = os.getenv("RABBIT_PASS", "admin123")
COLA = "solicitudes_inscripcion"


def validar(datos):
    """Devuelve (id_solicitud, curso_id, codigo_estudiante) o None si el mensaje no es válido."""
    try:
        id_solicitud = str(uuid.UUID(str(datos["id_solicitud"])))
        curso_id = int(datos["curso_id"])
        estudiante = str(datos["codigo_estudiante"]).strip()
    except (KeyError, ValueError, TypeError):
        return None
    if not estudiante:
        return None
    return id_solicitud, curso_id, estudiante


def procesar_inscripcion(conn, id_solicitud, curso_id, estudiante):
    """Procesa la solicitud en una sola transacción. Devuelve el resultado como texto."""
    with conn.cursor() as cur:
        # Idempotencia: si el UUID ya existe, no se repite la operación
        cur.execute("SELECT 1 FROM inscripciones WHERE id = %s", (id_solicitud,))
        if cur.fetchone():
            conn.rollback()
            return "DUPLICADO"

        # Consulta del curso; FOR UPDATE bloquea la fila para evitar descontar el mismo cupo dos veces
        cur.execute("SELECT cupos_disponibles FROM cursos WHERE id = %s FOR UPDATE", (curso_id,))
        fila = cur.fetchone()
        if fila is None:
            conn.rollback()
            return "CURSO_INEXISTENTE"
        if fila[0] <= 0:
            conn.rollback()
            return "SIN_CUPOS"

        # Descuento de cupo e inscripción: misma transacción
        cur.execute(
            "UPDATE cursos SET cupos_disponibles = cupos_disponibles - 1 WHERE id = %s",
            (curso_id,),
        )
        cur.execute(
            "INSERT INTO inscripciones (id, curso_id, codigo_estudiante) VALUES (%s, %s, %s)",
            (id_solicitud, curso_id, estudiante),
        )
    conn.commit()
    return "COMMIT"


def obtener_conexion(estado):
    """Reutiliza la conexión a PostgreSQL o la reabre si se perdió."""
    if estado["conn"] is None or estado["conn"].closed:
        estado["conn"] = psycopg2.connect(**PG)
        estado["conn"].autocommit = False
    return estado["conn"]


def crear_callback(estado):
    def callback(ch, method, properties, body):
        tag = method.delivery_tag

        # 1) Mensaje ilegible -> rechazo definitivo (no tiene sentido reintentar)
        try:
            datos = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            print("[RECHAZO DEFINITIVO] El mensaje no es un JSON válido: %r" % body)
            ch.basic_nack(delivery_tag=tag, requeue=False)
            return

        # 2) Datos incompletos o inválidos -> rechazo definitivo
        validado = validar(datos)
        if validado is None:
            print("[RECHAZO DEFINITIVO] Datos inválidos o incompletos: %s" % datos)
            ch.basic_nack(delivery_tag=tag, requeue=False)
            return
        id_solicitud, curso_id, estudiante = validado
        print("\n[CONSUMIDOR] Mensaje recibido -> solicitud %s | curso %s | estudiante %s"
              % (id_solicitud, curso_id, estudiante))

        # 3) Procesamiento transaccional
        try:
            conn = obtener_conexion(estado)
            resultado = procesar_inscripcion(conn, id_solicitud, curso_id, estudiante)
        except psycopg2.IntegrityError:
            # Otro proceso registró el mismo UUID justo antes: también es un duplicado
            estado["conn"].rollback()
            resultado = "DUPLICADO"
        except (psycopg2.Error, OSError) as error:
            # Fallo técnico recuperable (BD no disponible, etc.): el mensaje vuelve a la cola
            print("[ERROR TÉCNICO] %s" % str(error).strip())
            print("[NACK] El mensaje se devuelve a la cola para reintentarlo.")
            try:
                if estado["conn"] is not None:
                    estado["conn"].close()
            except Exception:
                pass
            estado["conn"] = None
            ch.basic_nack(delivery_tag=tag, requeue=True)
            time.sleep(3)
            return

        # 4) Resultado de negocio -> se gestiona y se confirma (ACK)
        if resultado == "COMMIT":
            print("[COMMIT] Inscripción registrada y cupo descontado.")
        elif resultado == "SIN_CUPOS":
            print("[ROLLBACK] El curso no tiene cupos disponibles. No se modificó nada.")
        elif resultado == "CURSO_INEXISTENTE":
            print("[ROLLBACK] El curso solicitado no existe. No se modificó nada.")
        elif resultado == "DUPLICADO":
            print("[DUPLICADO] La solicitud ya fue procesada. No se repite la operación.")

        ch.basic_ack(delivery_tag=tag)
        print("[ACK] Mensaje confirmado.")

    return callback


def main():
    estado = {"conn": None}

    conexion = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBIT_HOST,
            port=RABBIT_PORT,
            credentials=pika.PlainCredentials(RABBIT_USER, RABBIT_PASS),
            heartbeat=60,
        )
    )
    canal = conexion.channel()
    canal.queue_declare(queue=COLA, durable=True)
    canal.basic_qos(prefetch_count=1)  # un mensaje a la vez
    canal.basic_consume(
        queue=COLA,
        on_message_callback=crear_callback(estado),
        auto_ack=False,  # confirmación manual (ACK)
    )

    print("[CONSUMIDOR] Activo. Esperando solicitudes en la cola '%s'... (Ctrl+C para detener)" % COLA)
    try:
        canal.start_consuming()
    except KeyboardInterrupt:
        canal.stop_consuming()
        print("\n[CONSUMIDOR] Detenido.")
    finally:
        conexion.close()
        if estado["conn"] is not None and not estado["conn"].closed:
            estado["conn"].close()


if __name__ == "__main__":
    main()
