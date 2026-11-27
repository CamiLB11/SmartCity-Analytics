# SmartCity Analytics: Modelo documental de MongoDB

## 1. Introducción

SmartCity Analytics es un proyecto orientado al almacenamiento y análisis de información relacionada con edificios, medidores de consumo y condiciones ambientales. El sistema utiliza PostgreSQL y MongoDB para organizar los datos de acuerdo con sus características.

MongoDB se utiliza principalmente para almacenar las lecturas de los medidores y la información relacionada con eventos y alertas. Se eligió porque permite trabajar con documentos BSON, almacenar información anidada y manejar campos opcionales sin necesidad de que todos los documentos tengan exactamente la misma estructura.

El objetivo de esta implementación es contar con un modelo documental que permita importar los datos originales, consultar las mediciones, identificar consumos elevados y conservar información sobre las cargas realizadas.

## 2. Origen de los datos

Los datos utilizados provienen de archivos CSV que contienen lecturas de consumo de edificios y variables relacionadas con sus características y condiciones meteorológicas.

Para realizar la importación se utilizan cuatro archivos:

| Archivo | Tipo de medidor | Unidad |
|---|---|---|
| `trainM0.csv` | Electricidad | kWh |
| `trainM1.csv` | Agua helada | ton-hours |
| `trainM2.csv` | Vapor | lb |
| `trainM3.csv` | Agua caliente | kBtu |

Cada archivo contiene registros asociados a un tipo de medidor. Esta separación permite identificar el tipo de consumo y asignarle la unidad correspondiente.

También existe un archivo general llamado `Dataset.csv`, pero no se importa junto con los anteriores porque contiene otra representación de la misma población de lecturas. Cargar ambas representaciones podría provocar duplicaciones innecesarias.

El programa de importación procesa los archivos CSV y transforma cada fila en un documento de MongoDB.

## 3. Organización de la base de datos

La implementación utiliza cinco colecciones:

| Colección | Función |
|---|---|
| `sensor_readings` | Almacena las lecturas de los medidores |
| `sensor_events` | Registra eventos generados a partir de las mediciones |
| `alerts` | Guarda las alertas relacionadas con los eventos detectados |
| `sensor_catalog` | Mantiene información de identificación de los sensores |
| `import_runs` | Registra las ejecuciones del proceso de importación |

Se decidió utilizar cinco colecciones para separar la información según su función, sin dividir innecesariamente los datos en estructuras similares a las tablas de una base relacional.

Los documentos se relacionan mediante identificadores, como `sensor_id`, `reading_id` y `event_id`, según corresponda.

### 3.1. Representación general del modelo

```text
                 sensor_catalog
                       |
                    sensor_id
                       |
                       v
                sensor_readings
                       |
                    reading_id
                       |
                       v
                 sensor_events
                       |
                    event_id
                       |
                       v
                    alerts


                  import_runs
                       |
              Registro de las cargas
                 realizadas al sistema
```

Este esquema representa las relaciones lógicas entre las colecciones. MongoDB no requiere claves foráneas como PostgreSQL, por lo que estas relaciones se manejan mediante identificadores almacenados en los documentos.

La colección `import_runs` funciona como un registro administrativo de las importaciones y no necesita una relación obligatoria con cada lectura.

## 4. Colección sensor_readings

Esta es la colección principal del modelo documental.

Cada documento representa una lectura realizada por un medidor en un momento determinado.

En lugar de almacenar todos los campos del CSV al mismo nivel, la información se organiza en objetos anidados. Esto permite agrupar los datos relacionados y facilita su interpretación.

### 4.1. Estructura de los documentos

Los documentos contienen los siguientes componentes:

- `_id`: identificador único de la lectura.
- `sensor_id`: identificador del sensor.
- `timestamp`: fecha y hora de la medición.
- `edificio`: información relacionada con el edificio.
- `medicion`: tipo, valor y unidad de consumo.
- `clima`: variables meteorológicas disponibles.
- `metadata`: información adicional sobre el origen de los datos.

### 4.2. Ejemplo de documento

```javascript
{
  "_id": "0_0_1451606400",
  "sensor_id": "MTR-B0-T0",
  "timestamp": ISODate("2016-01-01T00:00:00.000Z"),

  "edificio": {
    "building_id": 0,
    "site_id": 0,
    "primary_use": "Education",
    "square_feet": 7432,
    "year_built": 2008
  },

  "medicion": {
    "tipo": 0,
    "valor": 0,
    "unidad": "kWh",
    "atributos": {
      "categoria": "electricidad",
      "magnitud": "energia_electrica"
    }
  },

  "clima": {
    "temperatura_aire": 25,
    "cobertura_nubes": 6,
    "temperatura_rocio": 20,
    "presion_nivel_mar": 1019.7,
    "direccion_viento": 0,
    "velocidad_viento": 0
  },

  "metadata": {
    "source_file": "trainM0.csv",
    "attribute_source": "meter_type_mapping_v1"
  }
}
```

Este ejemplo corresponde a una lectura obtenida durante las pruebas del sistema.

### 4.3. Identificadores de las lecturas

Para identificar cada lectura se utiliza una combinación del edificio, el tipo de medidor y la marca temporal original.

Por ejemplo:

`0_0_1451606400`

Este identificador permite reconocer una medición específica y evita insertar otra lectura con el mismo `_id` cuando se vuelve a procesar el archivo.

También se utiliza un identificador de sensor con el formato:

`MTR-B0-T0`

En este caso, `B0` corresponde al edificio y `T0` al tipo de medidor.

### 4.4. Documentos anidados

La información se agrupa según su función.

El objeto `edificio` contiene las características del edificio, mientras que `medicion` almacena los datos del consumo.

El objeto `clima` contiene las variables meteorológicas disponibles y `metadata` registra información relacionada con el origen de la lectura.

Esta organización permite realizar consultas sobre campos específicos, por ejemplo:

```javascript
// Busca las lecturas de edificios educativos
db.sensor_readings.find({
  "edificio.primary_use": "Education"
});
```

También permite consultar las mediciones de un tipo de medidor:

```javascript
// Busca las lecturas del medidor de electricidad
db.sensor_readings.find({
  "medicion.tipo": 0
});
```

## 5. Campos opcionales y datos semiestructurados

Una característica importante del modelo es que no todos los documentos necesitan contener exactamente los mismos campos.

En los archivos originales existen valores vacíos, especialmente en algunas variables meteorológicas y características de los edificios.

Durante la transformación se omiten los campos opcionales que no contienen información, en lugar de guardar valores `null` innecesarios.

Por ejemplo, una lectura puede incluir temperatura, velocidad del viento y presión atmosférica, mientras que otra puede contener únicamente algunas de esas variables.

Además, las mediciones se diferencian según el tipo de medidor y su unidad.

Se utilizan las siguientes categorías:

| Tipo | Categoría | Magnitud |
|---|---|---|
| 0 | Electricidad | Energía eléctrica |
| 1 | Agua helada | Energía térmica |
| 2 | Vapor | Masa |
| 3 | Agua caliente | Energía térmica |

Estos atributos describen el tipo de medición. No representan valores adicionales capturados por los sensores.

Esta flexibilidad es una de las razones por las que se utiliza MongoDB, ya que permite incorporar información adicional sin modificar una estructura de columnas para todos los registros.

## 6. Colección sensor_catalog

La colección `sensor_catalog` se utiliza para mantener información de identificación de los sensores.

Su propósito es contar con un registro de los medidores presentes en los datos y facilitar su localización mediante un identificador.

El campo `sensor_id` permite relacionar el catálogo con las lecturas almacenadas en `sensor_readings`.

Por ejemplo, una lectura con:

`MTR-B0-T0`

puede asociarse con el registro correspondiente del catálogo.

Esta separación evita depender únicamente de la información incluida en cada lectura para identificar los sensores existentes.

Durante la carga masiva se registraron 2.311 documentos en esta colección.

## 7. Colección sensor_events

La colección `sensor_events` almacena eventos relacionados con las lecturas de los sensores.

En la implementación actual, los eventos se generan automáticamente cuando una medición alcanza o supera los umbrales definidos para su tipo de medidor.

Estos eventos permiten conservar información sobre las detecciones realizadas por el sistema.

La relación con la lectura original se mantiene mediante identificadores, de manera que sea posible consultar qué medición produjo determinado evento.

Es importante diferenciar estos eventos de los incidentes urbanos reportados por fuentes externas. Los eventos generados actualmente corresponden a detecciones automáticas de consumo elevado.

Durante la carga masiva se generaron 42.388 eventos.

## 8. Colección alerts

La colección `alerts` almacena las alertas asociadas con los eventos detectados.

Cada alerta permite identificar una medición que cumple una condición de consumo elevado.

La información de detección incluye la severidad y referencias a la lectura y al evento que originaron la alerta.

Se utilizan dos niveles principales:

- `HIGH`: cuando el valor alcanza el umbral alto.
- `CRITICAL`: cuando el valor alcanza el umbral crítico.

La información adicional de las alertas permite consultar el tipo de medidor, el valor detectado, el límite aplicado y la versión de la regla utilizada.

### 8.1. Reglas de detección

Inicialmente se utilizaron límites generales para identificar consumos elevados. Sin embargo, estos límites no eran adecuados para todos los medidores, debido a que manejan unidades y rangos diferentes.

Por esta razón, se calcularon percentiles a partir de una muestra de 1.000 lecturas de cada tipo.

Se utilizó el percentil 95 como referencia para las alertas `HIGH` y el percentil 99 para las alertas `CRITICAL`.

| Medidor | HIGH (P95) | CRITICAL (P99) |
|---|---:|---:|
| Electricidad | 366 kWh | 1.139,52 kWh |
| Agua helada | 522,674 ton-hours | 2.101,56 ton-hours |
| Vapor | 6.625 lb | 55.125 lb |
| Agua caliente | 2.131,9 kBtu | 4.491,83 kBtu |

Cuando una lectura supera el umbral crítico, se clasifica como `CRITICAL`. Si supera el umbral alto, pero no el crítico, se clasifica como `HIGH`.

Los valores utilizados son referencias estadísticas para las pruebas del proyecto. No corresponden a límites oficiales de operación o seguridad.

Además, al haberse calculado con una muestra inicial, sería necesario volver a evaluarlos utilizando una población más representativa si el sistema se utilizara en un entorno real.

### 8.2. Ejemplo de consulta

```javascript
// Obtiene las alertas críticas registradas
db.alerts.find({
  severity: "CRITICAL"
});
```

También es posible filtrar por tipo de medidor:

```javascript
// Obtiene las alertas críticas de electricidad
db.alerts.find({
  severity: "CRITICAL",
  "metadata.meter_type": 0
});
```

Durante la carga masiva se generaron 42.388 alertas.

## 9. Colección import_runs

La colección `import_runs` registra las ejecuciones del proceso de importación.

Su función es mantener un historial de las cargas realizadas y facilitar la revisión del procesamiento de los archivos.

Esta información permite diferenciar entre la cantidad de registros procesados durante una ejecución y la cantidad de documentos únicos que permanecen almacenados.

Por ejemplo, al ejecutar dos veces una carga de 4.000 lecturas, el sistema mantuvo 4.000 documentos únicos en `sensor_readings`, mientras que el historial de importaciones aumentó.

Esto permite comprobar que una carga repetida no necesariamente implica la inserción de nuevos documentos.

## 10. Validación de documentos

El programa configura validadores para las cinco colecciones.

Los validadores permiten establecer condiciones sobre los documentos que se almacenan, como la presencia de determinados campos y los tipos de datos esperados.

Su objetivo es reducir la posibilidad de guardar documentos incompletos o con estructuras incorrectas.

La validación es importante porque MongoDB permite estructuras flexibles, pero esa flexibilidad no significa que deba aceptarse cualquier información.

Por esta razón, el modelo combina campos definidos con atributos opcionales.

## 11. Índices

Los índices se utilizan para mejorar el acceso a los documentos cuando se realizan búsquedas y filtros.

El identificador `_id` dispone de un índice único creado automáticamente por MongoDB.

Además, el script de implementación configura índices adicionales para apoyar las operaciones del sistema.

Los campos utilizados frecuentemente para identificar y consultar las lecturas incluyen:

- `sensor_id`
- `timestamp`
- `medicion.tipo`
- `edificio.building_id`

También se utilizan campos relacionados con la severidad y los identificadores de eventos y alertas.

Los índices permiten reducir la cantidad de documentos que MongoDB necesita examinar en determinadas consultas.

Sin embargo, agregar índices también implica un costo de almacenamiento y mantenimiento durante las escrituras. Por eso deben seleccionarse según las consultas que realmente se ejecutan.

## 12. Proceso de importación

La implementación se encuentra en el archivo `mongodb_modelo.js`.

Este programa permite crear las colecciones, importar los archivos CSV, configurar los índices y consultar el estado de la base de datos.

### 12.1. Inicialización

Para crear las colecciones y configurar la estructura inicial:

```powershell
node .\mongodb_modelo.js init
```

### 12.2. Carga de datos

Para importar las lecturas:

```powershell
node .\mongodb_modelo.js load
```

La cantidad máxima de filas procesadas por archivo se puede controlar mediante la variable `MAX_ROWS_PER_FILE`.

Por ejemplo, para procesar 150.000 filas de cada CSV desde PowerShell:

```powershell
$env:MAX_ROWS_PER_FILE = "150000"
node .\mongodb_modelo.js load
```

Como se utilizan cuatro archivos, esta configuración permite procesar hasta 600.000 filas.

### 12.3. Creación de índices

```powershell
node .\mongodb_modelo.js indexes
```

### 12.4. Consulta del estado

```powershell
node .\mongodb_modelo.js status
```

Este comando permite revisar la cantidad de documentos por colección y las estadísticas generales de almacenamiento.

Para seleccionar la base de datos utilizada en las pruebas finales:

```powershell
$env:DATABASE_NAME = "smartcity_analytics_final"
```

Si no se define esta variable, el programa utiliza el nombre configurado por defecto en el código.

## 13. Prevención de registros duplicados

Durante la importación se utilizan identificadores estables para las lecturas.

El programa puede actualizar documentos existentes en lugar de insertar una copia nueva cuando encuentra un registro con el mismo identificador.

Este comportamiento se conoce como `upsert`.

La ventaja es que permite volver a ejecutar una importación sin duplicar las lecturas que ya fueron almacenadas.

Se realizó una prueba procesando dos veces las mismas 4.000 filas.

Después de la segunda ejecución se mantuvieron:

| Colección | Documentos |
|---|---:|
| `sensor_readings` | 4.000 |
| `sensor_events` | 204 |
| `alerts` | 204 |
| `sensor_catalog` | 1.913 |

La colección `import_runs` pasó de 4 a 8 documentos, debido a que registra cada ejecución realizada.

Esto permitió comprobar que el proceso mantiene los registros únicos de las lecturas y sus detecciones correspondientes cuando se repite la carga con las mismas reglas.

## 14. Resultados de la carga masiva

Para comprobar el funcionamiento del modelo con una cantidad considerable de información, se realizó una carga de 150.000 filas por cada archivo CSV.

En total se procesaron 600.000 filas.

La base utilizada para esta prueba fue `smartcity_analytics_final`.

Los resultados fueron:

| Colección | Cantidad de documentos |
|---|---:|
| `sensor_readings` | 600.000 |
| `sensor_events` | 42.388 |
| `alerts` | 42.388 |
| `sensor_catalog` | 2.311 |
| `import_runs` | 8 |

El tamaño lógico de los datos reportado por MongoDB fue de aproximadamente 300,54 MB.

La carga terminó sin errores y permitió comprobar el funcionamiento de las cinco colecciones con un volumen de información mayor al utilizado durante las pruebas iniciales.

## 15. Justificación del uso de MongoDB

MongoDB se utiliza porque las lecturas de los sensores contienen información que puede variar entre registros.

Por ejemplo, algunos documentos incluyen más variables meteorológicas que otros y cada tipo de medidor representa una magnitud diferente.

El modelo documental permite agrupar información relacionada dentro de un mismo documento, lo cual facilita consultar una lectura junto con las características del edificio y las condiciones ambientales disponibles.

También permite incorporar atributos adicionales sin tener que modificar todas las estructuras existentes.

PostgreSQL continúa siendo útil para almacenar información relacional, donde es importante definir entidades, relaciones, claves primarias y claves foráneas.

En cambio, MongoDB se utiliza para manejar las lecturas y los registros operativos mediante documentos flexibles.

Ambas tecnologías se complementan dentro del proyecto.

## 16. Limitaciones y posibles mejoras

Aunque la implementación cumple con las operaciones principales de almacenamiento e importación, existen aspectos que podrían mejorarse.

En primer lugar, los umbrales de las alertas se calcularon utilizando una muestra inicial de datos. Para un sistema real sería conveniente recalcularlos con información más representativa y considerar las características de cada edificio y sensor.

También sería útil incorporar una fuente independiente de incidentes urbanos, ya que los eventos actuales se generan principalmente a partir de las mediciones de consumo.

Otra mejora sería automatizar completamente la reconciliación de alertas cuando se modifican las reglas de detección, de forma que el sistema pueda identificar cuáles siguen vigentes y cuáles ya no cumplen las condiciones.

Finalmente, los índices podrían evaluarse con estadísticas de ejecución para determinar cuáles ofrecen mejores resultados según las consultas más utilizadas.

## 17. Conclusiones

La implementación permitió construir un modelo documental para almacenar lecturas de medidores y organizar la información mediante cinco colecciones.

Se utilizaron documentos anidados, campos opcionales, identificadores estables, validadores e índices para mantener una estructura flexible y facilitar las consultas.

También se implementó un mecanismo de generación automática de eventos y alertas, utilizando límites diferentes según el tipo de medidor.

Las pruebas realizadas demostraron que el sistema puede procesar 600.000 lecturas y mantener los documentos únicos al repetir una importación con las mismas reglas.

En general, MongoDB permitió organizar la información de consumo y condiciones ambientales de una manera adecuada para el análisis de datos semiestructurados, manteniendo la posibilidad de ampliar el modelo conforme se incorporen nuevas fuentes de información.