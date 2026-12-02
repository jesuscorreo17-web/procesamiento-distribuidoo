-- Esquema inicial: inscripción a cursos electivos con cupos limitados

CREATE TABLE cursos (
    id                SERIAL PRIMARY KEY,
    nombre_curso      VARCHAR(120) NOT NULL,
    docente           VARCHAR(100) NOT NULL,
    horario           VARCHAR(60)  NOT NULL,
    cupos_disponibles INTEGER      NOT NULL CHECK (cupos_disponibles >= 0)
);

-- El id de la inscripción es el UUID de la solicitud: al ser clave primaria,
-- la base de datos impide registrar dos veces la misma solicitud (idempotencia).
CREATE TABLE inscripciones (
    id                UUID PRIMARY KEY,
    curso_id          INTEGER      NOT NULL REFERENCES cursos(id),
    codigo_estudiante VARCHAR(20)  NOT NULL,
    fecha_registro    TIMESTAMP    NOT NULL DEFAULT NOW()
);

INSERT INTO cursos (nombre_curso, docente, horario, cupos_disponibles) VALUES
    ('Inteligencia Artificial Aplicada', 'Dra. Marta Rojas',  'Lunes 6:00 - 8:00 pm',     5),
    ('Fotografía Digital',               'Mg. Carlos Pérez',  'Miércoles 4:00 - 6:00 pm', 3),
    ('Diseño de Videojuegos',            'Ing. Laura Gómez',  'Viernes 2:00 - 4:00 pm',   0);
