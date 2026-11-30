SET search_path TO smartcity, public;

-- 1. Sensores por tipo
SELECT c.nombre_categoria, COUNT(s.id_sensor) AS cantidad_sensores
FROM sensor s
JOIN categoria_sensor c ON s.id_categoria = c.id_categoria
GROUP BY c.nombre_categoria
ORDER BY cantidad_sensores DESC;

-- 2. Sensores por ubicación
SELECT u.nombre_zona, COUNT(s.id_sensor) AS total_sensores
FROM sensor s
JOIN edificio e ON s.building_id = e.building_id
JOIN ubicacion u ON e.id_ubicacion = u.id_ubicacion
GROUP BY u.nombre_zona
ORDER BY total_sensores DESC;

-- 3. Cantidad de sensores activos e inactivos
SELECT estado, COUNT(id_sensor) AS total
FROM sensor
GROUP BY estado;

-- 4. Número de sensores por organismo responsable (Usando LEFT JOIN)
SELECT o.nombre AS organismo, COUNT(s.id_sensor) AS total_sensores
FROM organismo_responsable o
LEFT JOIN sensor s ON o.id_organismo = s.id_organismo
GROUP BY o.nombre;

-- 5. Ubicaciones con mayor cantidad de sensores (Uso de CTE y Window Function RANK)
WITH ConteoSensores AS (
    SELECT
        u.nombre_zona,
        COUNT(s.id_sensor) AS total,
        RANK() OVER (ORDER BY COUNT(s.id_sensor) DESC) AS ranking
    FROM sensor s
    JOIN edificio e ON s.building_id = e.building_id
    JOIN ubicacion u ON e.id_ubicacion = u.id_ubicacion
    GROUP BY u.nombre_zona
)
SELECT nombre_zona, total
FROM ConteoSensores
WHERE ranking <= 5;

-- 6. Sensores instalados por año
SELECT EXTRACT(YEAR FROM fecha_instalacion) AS anio_instalacion, COUNT(id_sensor) AS cantidad
FROM sensor
GROUP BY anio_instalacion
ORDER BY anio_instalacion;

-- 7. Sensores sin actividad registrada (Usando LEFT JOIN)
SELECT s.id_sensor, s.nombre, s.estado
FROM sensor s
LEFT JOIN lectura_sensor l ON s.id_sensor = l.id_sensor
WHERE l.id_sensor IS NULL;

-- 8. Ranking de zonas monitoreadas (Uso de Window Function DENSE_RANK)
SELECT
    u.nombre_zona,
    COUNT(DISTINCT e.building_id) AS edificios_monitoreados,
    DENSE_RANK() OVER (ORDER BY COUNT(DISTINCT e.building_id) DESC) AS posicion_ranking
FROM ubicacion u
JOIN edificio e ON u.id_ubicacion = e.id_ubicacion
GROUP BY u.nombre_zona;

-- 9. Consulta utilizando la vista vw_resumen_sensores_zona
SELECT nombre_zona, nombre_categoria, cantidad_sensores, sensores_activos, sensores_inactivos
FROM vw_resumen_sensores_zona
WHERE sensores_activos > 0
ORDER BY cantidad_sensores DESC;

-- 10. Consulta utilizando la función almacenada fn_estadisticas_sensor_periodo
SELECT *
FROM fn_estadisticas_sensor_periodo(
    1,
    '2015-01-01 00:00:00'::TIMESTAMP,
    '2017-12-31 00:00:00'::TIMESTAMP
);
