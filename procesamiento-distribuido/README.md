# Procesamiento transaccional distribuido con RabbitMQ y PostgreSQL

Inscripción a cursos electivos con cupos limitados.

- **RabbitMQ**: middleware de mensajería (cola durable `solicitudes_inscripcion`).
- **PostgreSQL**: persistencia (tablas `cursos` e `inscripciones`).
- **Python**: `productor.py` envía solicitudes; `consumidor.py` las procesa con transacciones.
- **Docker**: ejecuta PostgreSQL y RabbitMQ.

## Archivos
`docker-compose.yml`, `init.sql`, `productor.py`, `consumidor.py`, `requirements.txt`

## Ejecución
```
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
docker compose up -d
docker ps
```
Terminal 1: `python consumidor.py`
Terminal 2: `python productor.py --curso 1 --estudiante 20231001`

## Credenciales
- PostgreSQL: `admin_cursos` / `cursos123`, base `universidad`, puerto 5432
- RabbitMQ: `admin` / `admin123`, AMQP 5672, panel web http://localhost:15672
