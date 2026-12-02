"""Productor: genera una solicitud de inscripción y la publica en RabbitMQ.

Uso:
    python productor.py --curso 1 --estudiante 20231001
    python productor.py --curso 1 --estudiante 20231001 --uuid <uuid>   # reenvío (idempotencia)
"""
import argparse
import json
import os
import uuid

import pika

RABBIT_HOST = os.getenv("RABBIT_HOST", "localhost")
RABBIT_PORT = int(os.getenv("RABBIT_PORT", "5672"))
RABBIT_USER = os.getenv("RABBIT_USER", "admin")
RABBIT_PASS = os.getenv("RABBIT_PASS", "admin123")
COLA = "solicitudes_inscripcion"


def main():
    parser = argparse.ArgumentParser(description="Envía una solicitud de inscripción a RabbitMQ")
    parser.add_argument("--curso", type=int, required=True, help="identificador del curso")
    parser.add_argument("--estudiante", required=True, help="código del estudiante")
    parser.add_argument("--uuid", default=None, help="UUID de la solicitud (si se omite, se genera uno nuevo)")
    args = parser.parse_args()

    solicitud = {
        "id_solicitud": args.uuid or str(uuid.uuid4()),
        "curso_id": args.curso,
        "codigo_estudiante": args.estudiante,
    }

    conexion = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBIT_HOST,
            port=RABBIT_PORT,
            credentials=pika.PlainCredentials(RABBIT_USER, RABBIT_PASS),
        )
    )
    canal = conexion.channel()

    # Cola durable: sobrevive a un reinicio de RabbitMQ
    canal.queue_declare(queue=COLA, durable=True)

    # delivery_mode=2: mensaje persistente (se guarda en disco)
    canal.basic_publish(
        exchange="",
        routing_key=COLA,
        body=json.dumps(solicitud),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )

    print("[PRODUCTOR] Solicitud enviada a la cola '%s':" % COLA)
    print(json.dumps(solicitud, indent=2))
    conexion.close()


if __name__ == "__main__":
    main()
