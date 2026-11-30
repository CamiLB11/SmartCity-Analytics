/*
SmartCity Analytics - Modelo documental y carga de MongoDB
Comandos:
node mongodb_modelo.js init
node mongodb_modelo.js load
node mongodb_modelo.js indexes
node mongodb_modelo.js status

La carga usa datos reales de los CSV
 */
'use strict';

const fs = require('fs');
const path = require('path');
const { MongoClient } = require('mongodb');
const { parse } = require('csv-parse');

// Dirección del servidor de MongoDB
// Primero revisa si se configuró MONGODB_URI en las variables de entorno
// Si no existe, utiliza el servidor local en el puerto 27017
const MONGO_URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017';
// Utilizamos la misma base de datos para las cargas y consultas del proyecto
const DATABASE_NAME = process.env.DATABASE_NAME || 'smartcity_analytics_final';
const DATA_DIRECTORY = process.env.DATA_DIRECTORY || path.join(__dirname, 'data');
const CSV_FILES = ['trainM0.csv', 'trainM1.csv', 'trainM2.csv', 'trainM3.csv'];
const BATCH_SIZE = 2000;
const MAX_ROWS_PER_FILE = Number(process.env.MAX_ROWS_PER_FILE || 0);

if (!Number.isSafeInteger(MAX_ROWS_PER_FILE) || MAX_ROWS_PER_FILE < 0) {
  throw new Error('MAX_ROWS_PER_FILE debe ser un entero mayor o igual a cero.');
}

// MongoDB diferencia los tipos numéricos de BSON. Acepto los tipos habituales
// porque el driver puede representar números enteros o decimales
const NUMERIC_TYPES = ['double', 'int', 'long', 'decimal'];
const numberSchema = () => ({ bsonType: NUMERIC_TYPES });
const integerSchema = () => ({ bsonType: ['int', 'long'] });

// Esta función construye los validadores de MongoDB
// requiredFields indica los campos que no pueden faltar
// y properties define qué tipo de dato acepta cada campo
// Así evitamos repetir la misma estructura en las colecciones
function schema(requiredFields, properties) {
  return {
    $jsonSchema: {
      bsonType: 'object',
      required: requiredFields,
      properties
    }
  };
}

// Las lecturas tienen objetos anidados para agrupar información relacionada
// El clima es opcional: si no hay datos, no guardamos un conjunto de null
const VALIDATORS = {
  sensor_readings: schema(
    ['sensor_id', 'timestamp', 'edificio', 'medicion', 'metadata'],
    {
      _id: { bsonType: 'string' },
      sensor_id: { bsonType: 'string' },
      timestamp: { bsonType: 'date' },
      edificio: {
        bsonType: 'object',
        required: ['building_id', 'site_id'],
        properties: {
          building_id: integerSchema(),
          site_id: integerSchema(),
          primary_use: { bsonType: 'string' },
          square_feet: numberSchema(),
          year_built: numberSchema(),
          floor_count: numberSchema()
        }
      },
      medicion: {
        bsonType: 'object',
        required: ['tipo', 'valor', 'unidad'],
        properties: {
          tipo: { enum: [0, 1, 2, 3] },
          valor: numberSchema(),
          unidad: { bsonType: 'string' }
        }
      },
      clima: { bsonType: 'object' },
      metadata: {
        bsonType: 'object',
        required: ['source_file'],
        properties: { source_file: { bsonType: 'string' } }
      }
    }
  ),

  // Un evento registra algo que ocurrió con un sensor
  // No es lo mismo que una lectura de consumo
  sensor_events: schema(
    ['sensor_id', 'building_id', 'site_id', 'event_type', 'timestamp', 'description', 'source'],
    {
      _id: { bsonType: ['string', 'objectId'] },
      sensor_id: { bsonType: 'string' },
      building_id: integerSchema(),
      site_id: integerSchema(),
      event_type: { bsonType: 'string' },
      timestamp: { bsonType: 'date' },
      description: { bsonType: 'string' },
      source: { bsonType: 'string' },
      metadata: { bsonType: 'object' }
    }
  ),

  // Las alertas se separan de los eventos porque tienen severidad y estado
  // Aquí solo defino la estructura
  alerts: schema(
    ['alert_type', 'severity', 'status', 'timestamp', 'sensor_id', 'building_id', 'site_id', 'message', 'source'],
    {
      _id: { bsonType: ['string', 'objectId'] },
      alert_type: { bsonType: 'string' },
      severity: { enum: ['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'] },
      status: { enum: ['OPEN', 'IN_PROGRESS', 'ACKNOWLEDGED', 'RESOLVED'] },
      timestamp: { bsonType: 'date' },
      sensor_id: { bsonType: 'string' },
      building_id: integerSchema(),
      site_id: integerSchema(),
      message: { bsonType: 'string' },
      source: { bsonType: 'string' },
      metadata: { bsonType: 'object' }
    }
  ),

  // Catálogo de identificadores lógicos que se obtienen del dataset
  sensor_catalog: schema(
    ['sensor_id', 'building_id', 'site_id', 'meter', 'unidad'],
    {
      _id: { bsonType: ['string', 'objectId'] },
      sensor_id: { bsonType: 'string' },
      building_id: integerSchema(),
      site_id: integerSchema(),
      meter: { enum: [0, 1, 2, 3] },
      unidad: { bsonType: 'string' },
      primary_use: { bsonType: 'string' },
      square_feet: numberSchema(),
      year_built: numberSchema(),
      floor_count: numberSchema()
    }
  ),

  // Registro de auditoría: permite saber qué archivo se procesó y cuándo
  import_runs: schema(
    ['file_name', 'processed', 'finished_at', 'status'],
    {
      _id: { bsonType: ['string', 'objectId'] },
      file_name: { bsonType: 'string' },
      processed: integerSchema(),
      finished_at: { bsonType: 'date' },
      status: { enum: ['COMPLETED'] },
      limit_per_file: integerSchema()
    }
  )
};

// Tipos del dataset ASHRAE: electricidad, agua fría, vapor y agua caliente
// Cada medidor conserva la unidad original de su lectura
const UNITS = {
  0: 'kWh',
  1: 'ton-hours',
  2: 'lb',
  3: 'kBtu'
};

/*
Límites de consumo calculados por tipo de medidor
HIGH corresponde al percentil 95 y CRITICAL al percentil 99
Se calcularon usando 1000 lecturas de cada tipo de medidor
*/
const ALERT_RULES = {
  0: { high: 366, critical: 1139.52 },
  1: { high: 522.674, critical: 2101.56 },
  2: { high: 6625, critical: 55125 },
  3: { high: 2131.9, critical: 4491.83 }
};

const ALERT_RULE_VERSION = 'percentiles-p95-p99-v1';



// Mapeo explícito: así puedo cambiar el nombre dentro del documento sin
// modificar los encabezados que vienen en los CSV originales
const CLIMATE_FIELDS = {
  air_temperature: 'temperatura_aire',
  cloud_coverage: 'cobertura_nubes',
  dew_temperature: 'temperatura_rocio',
  precip_depth_1_hr: 'precipitacion_1h',
  sea_level_pressure: 'presion_nivel_mar',
  wind_direction: 'direccion_viento',
  wind_speed: 'velocidad_viento'
};

// Un campo opcional vacío se interpreta como ausente. Si tiene contenido
// no numérico, prefiero reportarlo en vez de inventar un valor
function optionalNumber(value, fieldName) {
  if (value === undefined || value === null || String(value).trim() === '') {
    return undefined;
  }
  const number = Number(value);
  if (!Number.isFinite(number)) {
    throw new Error(`Valor numérico inválido en ${fieldName}: ${value}`);
  }
  return number;
}

function requiredNumber(value, fieldName, integer = false) {
  const number = optionalNumber(value, fieldName);
  if (number === undefined || (integer && !Number.isSafeInteger(number))) {
    throw new Error(`Campo obligatorio inválido: ${fieldName} = ${value}`);
  }
  return number;
}

// Una fila plana del CSV se convierte en una lectura documental y en
// una entrada para el catálogo de sensores
function transformRow(row, fileName) {

  // Convierte los valores del CSV a números
  // Los CSV se leen como texto, por eso necesitamos convertirlos antes de guardarlos en MongoDB
  const buildingId = requiredNumber(row.building_id, 'building_id', true);

  // Obtiene el identificador del sitio al que pertenece el edificio
  const siteId = requiredNumber(row.site_id, 'site_id', true);

  // Obtiene el tipo de medidor
  // En este dataset los tipos válidos son 0, 1, 2 y 3
  const meter = requiredNumber(row.meter, 'meter', true);

  // Obtiene el valor de consumo registrado por el medidor
  const value = requiredNumber(row.meter_reading, 'meter_reading');

  // Obtiene la fecha en formato Unix, expresada en segundos
  const seconds = requiredNumber(row.unixtimestamp, 'unixtimestamp', true);

  if (![0, 1, 2, 3].includes(meter)) {
    throw new Error(`Tipo de medidor fuera de rango: ${meter}`);
  }

  const timestamp = new Date(seconds * 1000);
  if (Number.isNaN(timestamp.getTime())) {
    throw new Error(`Fecha inválida en ${fileName}: ${seconds}`);
  }

  // El CSV no trae un identificador único para cada sensor
  // Por eso lo construimos con el edificio y el tipo de medidor
  // Esto permite relacionar las lecturas con su catálogo
  const sensorId = `MTR-B${buildingId}-T${meter}`;
  const edificio = { building_id: buildingId, site_id: siteId };

  const primaryUse = String(row.primary_use || '').trim();
  if (primaryUse) edificio.primary_use = primaryUse;

  for (const field of ['square_feet', 'year_built', 'floor_count']) {
    const number = optionalNumber(row[field], field);
    if (number !== undefined) edificio[field] = number;
  }

  // Solo agrego variables meteorológicas que realmente aparecen en la fila
  const clima = {};
  for (const [csvField, documentField] of Object.entries(CLIMATE_FIELDS)) {
    const number = optionalNumber(row[csvField], csvField);
    if (number !== undefined) clima[documentField] = number;
  }

  // ------------------- PRIMER OBJETO -------------------

  // Construye un identificador utilizando el edificio, el tipo de medidor
  // y la fecha de la lectura expresada en segundos

  // Esto permite reconocer la misma lectura cuando se vuelve a importar
  // La operación upsert utiliza este identificador para decidir si debe
  // insertar un documento nuevo o actualizar uno existente
  // Cada lectura tiene un identificador propio para evitar duplicados.
  const reading = {
    _id: `${buildingId}_${meter}_${seconds}`,
    sensor_id: sensorId,
    timestamp,
    edificio,
    medicion: { tipo: meter, valor: value, unidad: UNITS[meter] },
    metadata: { source_file: fileName }
  };

  if (Object.keys(clima).length > 0) reading.clima = clima;


  // Cada tipo de medidor tiene características diferentes
  // Guardo estos atributos dentro de medicion para no
  // obligar a todos los documentos a tener los mismos campos
  const tiposMedidor = {
    0: {
      categoria: 'electricidad',
      magnitud: 'energia_electrica'
    },
    1: {
      categoria: 'agua_helada',
      magnitud: 'energia_termica'
    },
    2: {
      categoria: 'vapor',
      magnitud: 'masa'
    },
    3: {
      categoria: 'agua_caliente',
      magnitud: 'energia_termica'
    }
  };

  reading.medicion.atributos = tiposMedidor[meter];

  // Identifico de dónde provienen estos atributos
  // Son descripciones del tipo de medidor, no mediciones adicionales
  reading.metadata.attribute_source = 'meter_type_mapping_v1';

  // ------------------- SEGUNDO OBJETO -------------------

  // Construyo la información general del sensor
  // A diferencia de reading, aquí no guardo cada consumo,
  // sino los datos que permiten identificar el medidor
  const catalog = {
    sensor_id: sensorId,
    building_id: buildingId,
    site_id: siteId,
    meter,
    unidad: UNITS[meter]
  };

  for (const field of ['primary_use', 'square_feet', 'year_built', 'floor_count']) {
    if (edificio[field] !== undefined) catalog[field] = edificio[field];
  }

  // Retorno ambos objetos 
  return { reading, catalog };  // En este punto todavía no se han guardado en MongoDB
}

// Creo las colecciones explícitamente para que tengan validación desde
// el principio. Si ya existen, actualizo el validador con collMod
async function initialize(db) {
  const existing = new Set(
    (await db.listCollections({}, { nameOnly: true }).toArray()).map(item => item.name)
  );

  for (const [name, validator] of Object.entries(VALIDATORS)) {
    if (!existing.has(name)) {
      await db.createCollection(name, {
        validator,
        validationLevel: 'strict',
        validationAction: 'error'
      });
      console.log(`Colección creada: ${name}`);
    } else {
      await db.command({
        collMod: name,
        validator,
        validationLevel: 'strict',
        validationAction: 'error'
      });
      console.log(`Validador actualizado: ${name}`);
    }
  }
}


/*
Revisa una lectura y comprueba si supera los límites
establecidos para su tipo de medidor
Si la lectura es normal, devuelve null
Si supera un límite, prepara un evento y una alerta
 */
function detectAnomaly(reading) {
  const meter = reading.medicion.tipo;
  const value = reading.medicion.valor;
  const rule = ALERT_RULES[meter];

  if (!rule) return null;

  let severity;

  if (value >= rule.critical) {
    severity = 'CRITICAL';
  } else if (value >= rule.high) {
    severity = 'HIGH';
  } else {
    return null;
  }

  // Utilizo el identificador de la lectura para que el evento
  // y la alerta tengan identificadores que se puedan reproducir
  const eventId = `EVENT-${reading._id}`;
  const alertId = `ALERT-${reading._id}`;

  const event = {
    _id: eventId,
    sensor_id: reading.sensor_id,
    building_id: reading.edificio.building_id,
    site_id: reading.edificio.site_id,
    event_type: 'HIGH_CONSUMPTION',
    timestamp: reading.timestamp,
    description: `Lectura fuera del límite: ${value} ${reading.medicion.unidad}`,
    source: 'automatic_detection',
    metadata: {
      reading_id: reading._id,
      meter_type: meter,
      measured_value: value,
      threshold: severity === 'CRITICAL' ? rule.critical : rule.high,
      severity,
      rule_version: ALERT_RULE_VERSION
    }
  };

  const alert = {
    _id: alertId,
    alert_type: 'CONSUMPTION_THRESHOLD',
    severity,
    status: 'OPEN', // Una alerta nueva comienza abierta porque todavía no ha sido atendida. Su estado es independiente de la severidad calculada para la lectura
    timestamp: reading.timestamp,
    sensor_id: reading.sensor_id,
    building_id: reading.edificio.building_id,
    site_id: reading.edificio.site_id,
    message: `Se detectó una lectura de ${value} ${reading.medicion.unidad}`,
    source: 'automatic_detection',
    metadata: {
    // Relaciono la alerta con el evento y la lectura que la originaron
    event_id: eventId,
    reading_id: reading._id,

    // Guardo el tipo de medidor para poder filtrar las alertas
    meter_type: meter,

    // Registro el valor y el límite que provocaron la alerta
    measured_value: value,
    threshold: severity === 'CRITICAL' ? rule.critical : rule.high,
    unit: reading.medicion.unidad,

    // Identifico la versión de las reglas utilizadas
    rule_version: ALERT_RULE_VERSION
  }
  };

  return { event, alert };
}



/*
Guarda los documentos por lotes (operaciones acumuladas)
Además de las lecturas y el catálogo, ahora también puede
guardar eventos y alertas detectados durante la importación
Cada arreglo corresponde a una colección diferente
bulkWrite permite ejecutar varias operaciones en un mismo lote
*/
async function flush(db, readings, catalogs, events, alerts) {

  if (readings.length > 0) {
    await db.collection('sensor_readings').bulkWrite(
      readings,
      { ordered: false }
    );
  }

  if (catalogs.length > 0) {
    await db.collection('sensor_catalog').bulkWrite(
      catalogs,
      { ordered: false }
    );
  }

  if (events.length > 0) {
    await db.collection('sensor_events').bulkWrite(
      events,
      { ordered: false }
    );
  }

  if (alerts.length > 0) {
    await db.collection('alerts').bulkWrite(
      alerts,
      { ordered: false }
    );
  }
}


async function importFile(db, fileName) {
  const filePath = path.join(DATA_DIRECTORY, fileName);
  if (!fs.existsSync(filePath)) {
    throw new Error(`No encontré el archivo: ${filePath}`);
  }

  // El stream lee progresivamente; no necesito cargar todo el CSV en RAM
  const parser = fs.createReadStream(filePath).pipe(parse({
    columns: true,
    bom: true,
    skip_empty_lines: true,
    trim: true
  }));

  // Mantengo un lote para cada colección que recibe documentos
  let readingBatch = [];
  let catalogBatch = [];
  let eventBatch = [];
  let alertBatch = [];
  let processed = 0;

  console.log(`Iniciando carga: ${fileName}`);

  for await (const row of parser) {
    if (MAX_ROWS_PER_FILE > 0 && processed >= MAX_ROWS_PER_FILE) break;

    // Esta instrucción llama a transformRow() y recibe sus resultados (los dos objetos)
    const { reading, catalog } = transformRow(row, fileName);
    const { _id } = reading;

    // Busco la lectura mediante su identificador único
    // Si ya existe, reemplazo el documento completo con los datos actuales
    // Si todavía no existe, MongoDB lo inserta gracias a upsert
    readingBatch.push({
      replaceOne: {
        filter: { _id },
        replacement: reading,
        upsert: true
      }
    });

    // Uso el identificador lógico como filtro para no duplicar el catálogo
    catalogBatch.push({
      updateOne: {
        filter: { sensor_id: catalog.sensor_id },
        update: { $set: catalog },
        upsert: true
      }
    });


    // Compruebo si la lectura supera alguno de los límites definidos.
    const anomaly = detectAnomaly(reading);

    if (anomaly) {

      // Si el evento ya existe, actualizo sus datos.
      // Si no existe, MongoDB crea el documento
      eventBatch.push({
        replaceOne: {
          filter: { _id: anomaly.event._id },
          replacement: anomaly.event,
          upsert: true
        }
      });

      // Creo la alerta solamente si todavía no existe
      // Así una carga repetida no vuelve a abrir una alerta resuelta
      alertBatch.push({
        updateOne: {
          filter: { _id: anomaly.alert._id },
          update: {
          // Actualizo la severidad y los datos de detección
          // No modifico status, para conservar el seguimiento de la alerta
          $set: {
            severity: anomaly.alert.severity,
            message: anomaly.alert.message,
            'metadata.event_id': anomaly.alert.metadata.event_id,
            'metadata.reading_id': anomaly.alert.metadata.reading_id,
            'metadata.meter_type': anomaly.alert.metadata.meter_type,
            'metadata.measured_value': anomaly.alert.metadata.measured_value,
            'metadata.threshold': anomaly.alert.metadata.threshold,
            'metadata.unit': anomaly.alert.metadata.unit,
            'metadata.rule_version': ALERT_RULE_VERSION
          },

          // Estos datos se asignan únicamente cuando la alerta
          // se crea por primera vez. Si ya estaba resuelta,
          // una nueva importación no cambia su estado a OPEN
          $setOnInsert: {
            alert_type: anomaly.alert.alert_type,
            status: 'OPEN',
            timestamp: anomaly.alert.timestamp,
            sensor_id: anomaly.alert.sensor_id,
            building_id: anomaly.alert.building_id,
            site_id: anomaly.alert.site_id,
            source: anomaly.alert.source
          }
        },
          upsert: true
        }
      });
    }


    processed++;
    
    if (readingBatch.length >= BATCH_SIZE) {

      // Guardo las lecturas, el catálogo y las anomalías del lote
      await flush(db, readingBatch, catalogBatch, eventBatch, alertBatch);

      // Vacío los arreglos para preparar el siguiente lote
      readingBatch = [];
      catalogBatch = [];
      eventBatch = [];
      alertBatch = [];

      if (processed % 20000 === 0) {
        console.log(`${fileName}: ${processed} filas`);
      }
    }

  }

  // Guardo los documentos restantes que no completaron un lote
  await flush(db, readingBatch, catalogBatch, eventBatch, alertBatch);

  // Registro la ejecución solo después de terminar la importación
  await db.collection('import_runs').insertOne({
    file_name: fileName,
    processed,
    finished_at: new Date(),
    status: 'COMPLETED',
    limit_per_file: MAX_ROWS_PER_FILE
  });

  console.log(`${fileName}: ${processed} filas procesadas`);
  return processed;
}

// Los índices se eligieron pensando en búsquedas por sensor, edificio,
// tipo de medidor, valor y fecha
async function createIndexes(db) {
  const specs = {
    sensor_readings: [
    [{ sensor_id: 1, timestamp: -1 }, 'idx_sensor_fecha'],
    [{ 'edificio.building_id': 1, timestamp: -1 }, 'idx_edificio_fecha'],
    [{ 'edificio.site_id': 1, timestamp: -1 }, 'idx_sitio_fecha'],
    [{ 'medicion.tipo': 1, 'medicion.valor': -1 }, 'idx_tipo_valor'],
    [{ 'edificio.primary_use': 1 }, 'idx_uso_edificio'],

    // Permite buscar lecturas por fecha sin filtrar por un sensor específico.
    // Se utiliza para consultar rangos de tiempo de todos los medidores
    [{ timestamp: -1 }, 'idx_fecha']
  ],
    
    sensor_events: [
      // Permite consultar el historial de eventos de un sensor
      [{ sensor_id: 1, timestamp: -1 }, 'idx_event_sensor_fecha'],

      // Facilita buscar eventos por categoría y fecha
      [{ event_type: 1, timestamp: -1 }, 'idx_event_tipo_fecha'],

      // Permite consultar los eventos de una zona en un período
      [{ site_id: 1, timestamp: -1 }, 'idx_event_zona_fecha']
    ],

    alerts: [
      // Permite filtrar las alertas según su gravedad y estado
      [{ severity: 1, status: 1, timestamp: -1 },
        'idx_alerta_severidad_estado'],

      // Permite revisar las alertas de un sensor específico
      [{ sensor_id: 1, timestamp: -1 }, 'idx_alerta_sensor_fecha'],

      // Facilita consultar las alertas de una zona
      [{ site_id: 1, timestamp: -1 }, 'idx_alerta_zona_fecha']
    ],

    sensor_catalog: [
      [{ sensor_id: 1 }, 'idx_catalog_sensor_unique'],
      [{ building_id: 1, meter: 1 }, 'idx_catalog_edificio_tipo']
    ],
    import_runs: [
      [{ finished_at: -1 }, 'idx_import_fecha']
    ]
  };

  for (const [collectionName, indexes] of Object.entries(specs)) {
    for (const [keys, name] of indexes) {
      await db.collection(collectionName).createIndex(keys, {
        name,
        ...(name === 'idx_catalog_sensor_unique' ? { unique: true } : {})
      });
    }
  }
  console.log('Índices creados o verificados.');
}

// Los conteos y tamaños sirven para presentar evidencia de la carga
// processed cuenta filas procesadas; no equivale necesariamente a documentos
// nuevos porque los upserts pueden actualizar lecturas existentes
async function showStatus(db) {
  for (const name of Object.keys(VALIDATORS)) {
    const count = await db.collection(name).countDocuments();
    console.log(`${name}: ${count.toLocaleString('es-CR')} documentos`);
  }
  const stats = await db.command({ dbStats: 1 });
  console.log(`Tamaño lógico de datos: ${stats.dataSize} bytes`);
  console.log(`Almacenamiento asignado: ${stats.storageSize} bytes`);
}

// Separo los modos para que init no importe datos por accidente
async function main() {
  const mode = process.argv[2];
  if (!['init', 'load', 'indexes', 'status'].includes(mode)) {
    console.error('Uso: node mongodb_modelo.js init | load | indexes | status');
    process.exitCode = 1;
    return;
  }

  const client = new MongoClient(MONGO_URI);
  try {
    await client.connect();
    console.log(`Conectada a la base: ${DATABASE_NAME}`);
    const db = client.db(DATABASE_NAME);

    
    if (mode === 'init') {
      // Preparo las colecciones, sus validadores y los índices
      // sin importar todavía los archivos CSV
      await initialize(db);
      await createIndexes(db);
    }

    if (mode === 'load') {
      await initialize(db);
      let total = 0;
      for (const fileName of CSV_FILES) total += await importFile(db, fileName);
      await createIndexes(db);
      console.log(`Filas procesadas en esta ejecución: ${total}`);
      await showStatus(db);
    }
    if (mode === 'indexes') await createIndexes(db);
    if (mode === 'status') await showStatus(db);
  } catch (error) {
    console.error('Error durante la ejecución:', error);
    process.exitCode = 1;
  } finally {
    await client.close();
  }
}

if (require.main === module) main();

// Exporto estas funciones para poder probar la transformación y validadores
// sin tener que conectar a MongoDB ni cargar todos los CSV
module.exports = { transformRow, VALIDATORS, createIndexes };