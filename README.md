# SmartCity Analytics - Arquitectura de Datos (Fase 1)

SmartCity Analytics es una plataforma de gestión y análisis de datos urbanos que integra información proveniente de sensores IoT, estaciones meteorológicas y medidores de infraestructura.

El proyecto utiliza PostgreSQL y MongoDB para almacenar y consultar la información según sus características.

## 1. Arquitectura de almacenamiento

El sistema utiliza una arquitectura híbrida con dos bases de datos:

**PostgreSQL (modelo relacional):**

Se encarga de almacenar los datos estructurados, las entidades principales y sus relaciones. Permite mantener la integridad referencial mediante llaves primarias, llaves foráneas y restricciones.

**MongoDB (modelo documental):**

Se utiliza para almacenar las lecturas de los medidores, eventos y alertas. Permite trabajar con documentos anidados, campos opcionales y estructuras que pueden variar según el tipo de información.

La combinación de ambas tecnologías permite aprovechar las características de cada modelo de almacenamiento.

## 2. Estructura del repositorio

El proyecto está organizado en dos carpetas principales:

### PostgreSQL

Contiene los archivos relacionados con el modelo relacional:

- `Esquema_smartcity.sql`: creación de tablas, relaciones y restricciones.
- `Carga_dataset.sql`: carga y procesamiento de datos desde archivos CSV.
- `Consultas_PostgreSQL.sql`: consultas y operaciones de análisis.
- Otros scripts de validación, índices y procedimientos.

### MongoDB

Contiene los archivos relacionados con el modelo documental:

- `mongodb_modelo.js`: creación de colecciones, validadores, índices e importación de datos.
- `consultas_mongo.js`: operaciones y consultas sobre las colecciones.
- `modelo_documental.md`: explicación de la estructura documental y las decisiones de diseño.
- `analizar_datos.js`: análisis estadístico de las mediciones y alertas.
- `verificar_documentos.js`: revisión de documentos almacenados.
- `package.json`: dependencias necesarias para ejecutar los scripts.

Los archivos CSV se colocan dentro de `mongodb/data`.

## 3. Flujo de procesamiento en PostgreSQL

El procesamiento de los datos relacionales se divide en tres etapas:

1. **Staging:** los datos originales se cargan temporalmente en tablas que permiten procesar los archivos CSV.
2. **Normalización:** la información se organiza en las tablas correspondientes, aplicando las relaciones y restricciones del modelo.
3. **Consultas:** se realizan operaciones para analizar los registros, obtener estadísticas y consultar información relacionada con edificios y sensores.

## 4. Modelo documental de MongoDB

MongoDB utiliza cinco colecciones:

| Colección | Descripción |
|---|---|
| `sensor_readings` | Lecturas de consumo de los medidores |
| `sensor_events` | Eventos generados a partir de las mediciones |
| `alerts` | Alertas asociadas con los eventos detectados |
| `sensor_catalog` | Información de identificación de sensores |
| `import_runs` | Historial de las importaciones realizadas |

Las lecturas se almacenan mediante documentos que agrupan información del edificio, la medición, las variables meteorológicas y los metadatos.

Los documentos pueden contener campos opcionales dependiendo de la información disponible.

Para evitar registros duplicados, se utilizan identificadores estables y operaciones de actualización o inserción (`upsert`).

## 5. Archivos utilizados en MongoDB

La importación se realiza a partir de cuatro archivos CSV:

| Archivo | Medidor | Unidad |
|---|---|---|
| `trainM0.csv` | Electricidad | kWh |
| `trainM1.csv` | Agua helada | ton-hours |
| `trainM2.csv` | Vapor | lb |
| `trainM3.csv` | Agua caliente | kBtu |

Cada archivo contiene mediciones de un tipo específico de medidor.

El programa transforma las filas de los CSV en documentos BSON y los almacena en MongoDB.

## 6. Instalación y ejecución de MongoDB

Para ejecutar el proyecto es necesario tener instalados Node.js y MongoDB.

Desde una terminal ubicada en la raíz del repositorio, ingresar a la carpeta:

```powershell
cd .\mongodb
```

Instalar las dependencias:

```powershell
npm install
```

El servidor de MongoDB debe estar ejecutándose antes de iniciar la importación.

### 6.1. Configurar la base de datos

El nombre de la base se puede establecer mediante una variable de entorno:

```powershell
$env:DATABASE_NAME = "smartcity_analytics_final"
```

Si no se configura, el programa utiliza el nombre definido por defecto en `mongodb_modelo.js`.

### 6.2. Crear las colecciones

```powershell
node .\mongodb_modelo.js init
```

Este comando crea las colecciones y configura sus validadores e índices.

### 6.3. Importar los datos

Para realizar una carga de prueba con 1.000 filas por archivo:

```powershell
$env:MAX_ROWS_PER_FILE = "1000"
node .\mongodb_modelo.js load
```

Para procesar 150.000 filas por archivo:

```powershell
$env:MAX_ROWS_PER_FILE = "150000"
node .\mongodb_modelo.js load
```

Esta configuración permite procesar hasta 600.000 filas entre los cuatro archivos.

### 6.4. Consultar el estado de la base

```powershell
node .\mongodb_modelo.js status
```

Este comando muestra la cantidad de documentos de cada colección y las estadísticas generales de almacenamiento.

### 6.5. Verificar los índices

```powershell
node .\mongodb_modelo.js indexes
```

### 6.6. Analizar las mediciones

```powershell
node .\analizar_datos.js
```

Este archivo permite consultar valores mínimos, máximos, promedios, desviaciones y percentiles por tipo de medidor.

También muestra la cantidad de alertas registradas.

## 7. Generación de eventos y alertas

El sistema identifica lecturas que superan determinados umbrales de consumo.

Para definir estos límites se calcularon percentiles a partir de una muestra de 1.000 lecturas por tipo de medidor.

Se utiliza el percentil 95 para identificar consumos altos (`HIGH`) y el percentil 99 para consumos críticos (`CRITICAL`).

Los límites se definen por tipo de medidor porque cada uno utiliza unidades y rangos diferentes.

Estos umbrales se utilizan como criterios estadísticos de prueba y no representan límites oficiales de seguridad.

Los eventos generados actualmente corresponden a detecciones automáticas de consumo elevado.

## 8. Resultados de las pruebas

Se realizó una carga masiva utilizando 150.000 filas de cada archivo CSV.

Los resultados obtenidos fueron:

| Colección | Documentos |
|---|---:|
| `sensor_readings` | 600.000 |
| `sensor_events` | 42.388 |
| `alerts` | 42.388 |
| `sensor_catalog` | 2.311 |
| `import_runs` | 8 |

La base utilizada para esta prueba fue `smartcity_analytics_final`.

El tamaño lógico de los datos reportado por MongoDB fue de aproximadamente 300,54 MB.

También se comprobó que, al ejecutar nuevamente una carga de prueba con los mismos registros y reglas, no se duplicaron las lecturas ni sus alertas asociadas.

## 9. Consideraciones

Los archivos CSV deben estar disponibles en la carpeta `mongodb/data` para realizar la importación.

Los datos almacenados en una instancia local de MongoDB no se incluyen automáticamente al subir el repositorio a GitHub. Para reproducir los resultados es necesario ejecutar los scripts de importación sobre una instancia de MongoDB.

El archivo `modelo_documental.md` contiene una explicación más detallada de las colecciones, los campos, las relaciones lógicas, los índices y las decisiones de diseño.

## 10. Conclusión

La arquitectura implementada permite trabajar con datos estructurados y semiestructurados mediante PostgreSQL y MongoDB.

El modelo relacional facilita la organización de entidades y relaciones, mientras que el modelo documental permite almacenar lecturas de sensores con información anidada y campos variables.

Las pruebas de MongoDB permitieron comprobar el procesamiento de 600.000 lecturas, la generación automática de eventos y alertas, y el control de registros duplicados durante las importaciones.