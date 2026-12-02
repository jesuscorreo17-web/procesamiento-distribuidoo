# Guion de sustentación (10 min máximo)

## ANTES de la clase (dejar todo listo)
En el Codespace, en la carpeta del proyecto:
```
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
docker compose up -d
sleep 20
docker ps
```
Abre **3 cosas**:
- **Terminal 1** (consumidor): `source venv/bin/activate` y déjala lista, sin ejecutar nada.
- **Terminal 2** (productor y consultas): `source venv/bin/activate` y luego:
  ```
  export PSQL='docker exec postgres-cursos psql -U admin_cursos -d universidad'
  ```
- **Pestaña del panel de RabbitMQ**: pestaña "Puertos" del Codespace, puerto 15672, abrir en el navegador. Usuario `admin`, contraseña `admin123`. Ve a la pestaña **Queues**.
- Tener a mano el diagrama de arquitectura (`diagrama_arquitectura.png`).

---

## 1. Contextualización y arquitectura (2 min)
**Muestra** el diagrama.
**Dices:** "Una universidad recibe solicitudes de inscripción a cursos electivos con cupos limitados. Para que quien solicita no dependa directamente de quien procesa, uso RabbitMQ como intermediario.
- El **productor** (Python) genera la solicitud con un UUID, el curso y el código del estudiante, y la publica en la cola. No sabe quién la va a procesar.
- **RabbitMQ** guarda el mensaje en la cola durable `solicitudes_inscripcion` hasta que alguien lo consuma.
- El **consumidor** (Python) recibe el mensaje, consulta en **PostgreSQL** los cupos del curso y, en una sola transacción, descuenta el cupo y registra la inscripción.
- **PostgreSQL** guarda los datos de forma persistente.
- **Docker** levanta PostgreSQL y RabbitMQ con `docker compose`."

## 2. Demostración (6 min)

### Estado inicial (30 s)
Terminal 2:
```
docker ps
$PSQL -c "SELECT * FROM cursos ORDER BY id;"
$PSQL -c "SELECT * FROM inscripciones;"
```
**Dices:** "Hay tres cursos. El 1 tiene 5 cupos, el 2 tiene 3, y el 3 tiene 0. No hay inscripciones."

Terminal 1: arranca el consumidor y déjalo corriendo:
```
python consumidor.py
```

### Escenario 1: COMMIT (1 min)
Terminal 2:
```
python productor.py --curso 1 --estudiante 20231001 --uuid 11111111-1111-1111-1111-111111111111
```
**Se ve:** en Terminal 1, `[COMMIT]` y `[ACK]`.
```
$PSQL -c "SELECT id, nombre_curso, cupos_disponibles FROM cursos ORDER BY id;"
$PSQL -c "SELECT * FROM inscripciones;"
```
**Dices:** "RabbitMQ entregó el mensaje, el consumidor lo procesó, el curso 1 bajó de 5 a 4 cupos y quedó registrada la inscripción. El descuento y el registro van en la misma transacción, por eso se confirman juntos con COMMIT."

### Escenario 2: ROLLBACK (1 min)
```
python productor.py --curso 3 --estudiante 20231004
```
**Se ve:** `[ROLLBACK] El curso no tiene cupos disponibles`.
```
$PSQL -c "SELECT id, nombre_curso, cupos_disponibles FROM cursos ORDER BY id;"
$PSQL -c "SELECT * FROM inscripciones;"
```
**Dices:** "El curso 3 no tiene cupos. El consumidor hace ROLLBACK, así que no cambia ni los cupos ni las inscripciones. Es un rechazo definitivo por regla de negocio, no un error técnico; por eso se confirma el mensaje con ACK y no se reintenta."

### Escenario 3: Comunicación asíncrona y desacoplamiento temporal (1.5 min)
Terminal 1: presiona `Ctrl+C` para **detener el consumidor**.
Terminal 2:
```
python productor.py --curso 1 --estudiante 20231002
python productor.py --curso 2 --estudiante 20231003
docker exec rabbitmq-cursos rabbitmqctl list_queues name messages_ready messages_unacknowledged
```
**Se ve:** `solicitudes_inscripcion   2   0`. Muéstralo también en el panel web: columna **Ready = 2**.
**Dices:** "Con el consumidor apagado, el productor siguió enviando sin problema. Los mensajes quedaron esperando en estado Ready en RabbitMQ. El productor no depende de que el consumidor esté activo."

Terminal 1: `python consumidor.py` (reiniciarlo).
**Se ve:** procesa los dos mensajes con `[COMMIT]`.
```
$PSQL -c "SELECT id, nombre_curso, cupos_disponibles FROM cursos ORDER BY id;"
$PSQL -c "SELECT * FROM inscripciones;"
```
**Dices:** "Al reiniciar, el consumidor tomó los mensajes pendientes y los procesó. No se perdió ninguna solicitud."

### Escenario 4: Idempotencia (1 min)
Reenvía **la misma solicitud del escenario 1** (mismo UUID, curso y estudiante):
```
python productor.py --curso 1 --estudiante 20231001 --uuid 11111111-1111-1111-1111-111111111111
```
**Se ve:** `[DUPLICADO] La solicitud ya fue procesada`.
```
$PSQL -c "SELECT id, nombre_curso, cupos_disponibles FROM cursos ORDER BY id;"
$PSQL -c "SELECT * FROM inscripciones;"
```
**Dices:** "El consumidor detectó que ese UUID ya estaba registrado y no repitió la operación: no hay una segunda inscripción ni se descontó otro cupo. Esto es importante porque en mensajería un mensaje puede llegar más de una vez."

**Valores finales esperados:** curso 1 = **3** cupos, curso 2 = **2**, curso 3 = **0**, y **3 inscripciones**.

## 3. Conclusiones y preguntas (2 min)
**Dices:** "La comunicación asíncrona desacopla al productor del consumidor: pueden fallar o apagarse por separado sin perder solicitudes. Las transacciones garantizan que el descuento del cupo y el registro de la inscripción se hagan juntos o no se haga ninguno. Y la idempotencia, con el UUID como clave primaria, evita duplicar la operación si el mensaje se reenvía."

---

## Código a explicar si lo piden (en `consumidor.py`)
- `auto_ack=False` y `basic_ack`: la confirmación es **manual**, solo después de gestionar la solicitud.
- `SELECT ... FOR UPDATE`: bloquea la fila del curso para que dos consumidores no descuenten el mismo cupo.
- `procesar_inscripcion`: el `UPDATE` de cupos y el `INSERT` de la inscripción son una sola transacción (`COMMIT` o `ROLLBACK`).
- `inscripciones.id` es UUID y clave primaria: así se detectan los duplicados.
- `basic_nack(requeue=True)`: si PostgreSQL cae (fallo técnico), el mensaje **vuelve a la cola**. En cambio, sin cupos o datos inválidos es un **rechazo definitivo**.
- Cola `durable=True` y mensaje `delivery_mode=2`: sobreviven a un reinicio de RabbitMQ.

## Preguntas probables
- **¿Qué pasa si el consumidor se cae a mitad de una transacción?** PostgreSQL deshace la transacción, el mensaje no tiene ACK, y RabbitMQ lo vuelve a entregar.
- **¿Por qué la cola es durable?** Para que no se pierda si RabbitMQ se reinicia.
- **¿Qué diferencia hay entre rechazo definitivo y fallo técnico recuperable?** El primero es una regla de negocio (sin cupos): reintentar da el mismo resultado. El segundo es temporal (BD caída): se reintenta.
- **¿Y si dos consumidores toman la última plaza al mismo tiempo?** El `FOR UPDATE` bloquea la fila: el segundo espera y luego ve que ya no hay cupo.
- **¿Qué es el patrón Saga?** Una serie de transacciones locales con compensaciones si alguna falla; aquí todo está en una sola base de datos, por eso basta una transacción.

## Reiniciar todo en limpio (antes de presentar o después de ensayar)
```
docker compose down -v
docker compose up -d
sleep 20
```
