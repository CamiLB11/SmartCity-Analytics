'use strict';

const { MongoClient } = require('mongodb');

const MONGO_URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017';
const DEFAULT_DB = process.env.DATABASE_NAME || 'smartcity_analytics_final';


node .\consultas_mongo.js all --db=smartcity_analytics_finalconst CRUD_IDS = {
  alert: 'crud-demo-alert-01',
  event1: 'crud-demo-event-01',
  event2: 'crud-demo-event-02'
};

// Utilidades de CLI y formato

function parseArgs(argv) {
  const command = (argv[0] || 'help').toLowerCase();
  const opts = {};

  for (const arg of argv.slice(1)) {
    if (!arg.startsWith('--')) continue;
    const eqIndex = arg.indexOf('=');
    if (eqIndex === -1) {
      opts[arg.slice(2)] = true;
    } else {
      const key = arg.slice(2, eqIndex);
      const value = arg.slice(eqIndex + 1);
      opts[key] = value;
    }
  }

  return { command, opts };
}

function toInt(value, fallback) {
  if (value === undefined) return fallback;
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) {
    throw new Error(`Parámetro entero inválido: ${value}`);
  }
  return parsed;
}

function toNum(value, fallback) {
  if (value === undefined) return fallback;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) {
    throw new Error(`Parámetro numérico inválido: ${value}`);
  }
  return parsed;
}

function toDate(value, fallbackIso) {
  const date = new Date(value || fallbackIso);
  if (Number.isNaN(date.getTime())) {
    throw new Error(`Fecha inválida: ${value}`);
  }
  return date;
}

function toMB(bytes) {
  return Number((bytes / (1024 * 1024)).toFixed(2));
}

function printHeader(title) {
  console.log(`\n${'='.repeat(72)}`);
  console.log(title);
  console.log('='.repeat(72));
}

function printResult(label, data) {
  console.log(`\n--- ${label} ---`);
  if (Array.isArray(data)) {
    console.log(`Registros retornados: ${data.length}`);
    if (data.length === 0) {
      console.log('(Sin resultados para los filtros indicados)');
      return;
    }
    const isFlat = data.every(
      item =>
        item &&
        typeof item === 'object' &&
        Object.values(item).every(v => v === null || typeof v !== 'object' || v instanceof Date)
    );
    if (isFlat) {
      console.table(data);
    } else {
      console.log(JSON.stringify(data, null, 2));
    }
  } else {
    console.log(JSON.stringify(data, null, 2));
  }
}

//Estadisticas de la base de datos e indices

async function runStats(db) {
  printHeader('ESTADÍSTICAS GENERALES DE MONGODB');

  const collections = [
    'sensor_readings',
    'sensor_events',
    'alerts',
    'sensor_catalog',
    'import_runs'
  ];

  const counts = [];
  for (const name of collections) {
    const count = await db.collection(name).countDocuments();
    const indexes = await db.collection(name).indexes();
    counts.push({
      coleccion: name,
      documentos: count,
      indices: indexes.length
    });
  }
  console.table(counts);

  const stats = await db.command({ dbStats: 1 });
  console.table([
    {
      base_datos: stats.db,
      colecciones: stats.collections,
      documentos_totales: stats.objects,
      datos_MB: toMB(stats.dataSize),
      almacenamiento_MB: toMB(stats.storageSize),
      indices_MB: toMB(stats.indexSize),
      total_MB: toMB(stats.storageSize + stats.indexSize)
    }
  ]);

  console.log('\nDetalle de índices configurados:');
  for (const name of collections) {
    const indexes = await db.collection(name).indexes();
    const names = indexes.map(idx => `${idx.name} ${JSON.stringify(idx.key)}`);
    console.log(`  [${name}] -> ${names.join(' | ')}`);
  }
}

// Operaciones CRUD

async function cleanupCrudDemo(db) {
  const a = await db.collection('alerts').deleteMany({ _id: CRUD_IDS.alert });
  const e = await db
    .collection('sensor_events')
    .deleteMany({ _id: { $in: [CRUD_IDS.event1, CRUD_IDS.event2] } });
  return { alertsDeleted: a.deletedCount, eventsDeleted: e.deletedCount };
}

async function runCrud(db, opts = {}) {
  printHeader('OPERACIONES CRUD (insertOne, insertMany, findOne, find, updateOne, updateMany, deleteOne)');

  const buildingId = toInt(opts.building, 46);
  const sensorId = opts.sensor || `MTR-B${buildingId}-T0`;

  // Limpieza previa para que el comando pueda ejecutarse varias veces
  await cleanupCrudDemo(db);

  // insertOne (alerta manual)
  const insertOneRes = await db.collection('alerts').insertOne({
    _id: CRUD_IDS.alert,
    alert_type: 'MANUAL_INSPECTION',
    severity: 'MEDIUM',
    status: 'OPEN',
    timestamp: new Date(),
    sensor_id: sensorId,
    building_id: buildingId,
    site_id: 0,
    message: 'Revisión programada por inspección técnica de demostración',
    source: 'dashboard_manual',
    metadata: {
      meter_type: 0,
      origin: 'crud_demo'
    }
  });
  console.log(`insertOne (alerts): insertedId = ${insertOneRes.insertedId}`);

  // insertMany (dos eventos tecnicos)
  const insertManyRes = await db.collection('sensor_events').insertMany([
    {
      _id: CRUD_IDS.event1,
      sensor_id: 'MTR-B10-T1',
      building_id: 10,
      site_id: 1,
      event_type: 'CONNECTION_LOST',
      timestamp: new Date(),
      description: 'Pérdida temporal de señal con el gateway principal',
      source: 'system_monitor',
      metadata: { origin: 'crud_demo' }
    },
    {
      _id: CRUD_IDS.event2,
      sensor_id: 'MTR-B12-T1',
      building_id: 12,
      site_id: 1,
      event_type: 'BATTERY_LOW',
      timestamp: new Date(),
      description: 'Batería del nodo por debajo del 15%',
      source: 'system_monitor',
      metadata: { origin: 'crud_demo' }
    }
  ]);
  console.log(`insertMany (sensor_events): insertedCount = ${insertManyRes.insertedCount}`);

  // findOne (lectura usando subdocumento edificio.building_id)
  const reading = await db.collection('sensor_readings').findOne(
    { 'edificio.building_id': buildingId },
    {
      projection: {
        sensor_id: 1,
        timestamp: 1,
        'edificio.building_id': 1,
        'edificio.primary_use': 1,
        'medicion.valor': 1,
        'medicion.unidad': 1
      }
    }
  );
  printResult(`findOne (sensor_readings, edificio.building_id=${buildingId})`, reading);

  // find (alertas abiertas mas recientes)
  const openAlerts = await db
    .collection('alerts')
    .find(
      { status: 'OPEN' },
      { projection: { sensor_id: 1, severity: 1, status: 1, timestamp: 1, message: 1 } }
    )
    .sort({ timestamp: -1 })
    .limit(5)
    .toArray();
  printResult('find (alertas con status=OPEN)', openAlerts);

  // updateOne (cambiar estado de la alerta de prueba a IN_PROGRESS)
  const updateOneRes = await db.collection('alerts').updateOne(
    { _id: CRUD_IDS.alert, status: 'OPEN' },
    {
      $set: {
        status: 'IN_PROGRESS',
        'metadata.updated_by': 'operador_demo'
      }
    }
  );
  console.log(
    `\n5. updateOne (alerts ${_idLabel(CRUD_IDS.alert)}): matched=${updateOneRes.matchedCount}, modified=${updateOneRes.modifiedCount}`
  );

  // updateMany (marcar eventos de perdida de conexion para envio de tecnico)
  const updateManyRes = await db.collection('sensor_events').updateMany(
    { _id: { $in: [CRUD_IDS.event1, CRUD_IDS.event2] }, event_type: 'CONNECTION_LOST' },
    { $set: { 'metadata.requires_technician': true } }
  );
  console.log(
    `updateMany (sensor_events CONNECTION_LOST): matched=${updateManyRes.matchedCount}, modified=${updateManyRes.modifiedCount}`
  );

  // deleteOne (eliminar segundo evento de prueba)
  const deleteOneRes = await db.collection('sensor_events').deleteOne({ _id: CRUD_IDS.event2 });
  console.log(
    `deleteOne (sensor_events ${_idLabel(CRUD_IDS.event2)}): deletedCount=${deleteOneRes.deletedCount}`
  );

  if (!opts.keep) {
    await cleanupCrudDemo(db);
    console.log('(Documentos temporales de prueba CRUD limpiados automáticamente (usar --keep para conservarlos))');
  }
}

function _idLabel(id) {
  return `_id="${id}"`;
}


// Q1 (ultimas lecturas de un sensor)
async function q1(db, opts = {}) {
  const sensor = opts.sensor || 'MTR-B46-T0';
  const limit = toInt(opts.limit, 10);

  const res = await db
    .collection('sensor_readings')
    .find(
      { sensor_id: sensor },
      {
        projection: {
          _id: 0,
          sensor_id: 1,
          timestamp: 1,
          'edificio.building_id': 1,
          'medicion.valor': 1,
          'medicion.unidad': 1
        }
      }
    )
    .sort({ timestamp: -1 })
    .limit(limit)
    .toArray();

  const formatted = res.map(d => ({
    sensor_id: d.sensor_id,
    building_id: d.edificio?.building_id,
    valor: d.medicion?.valor,
    unidad: d.medicion?.unidad,
    timestamp: d.timestamp.toISOString()
  }));

  printResult(`Q1: Últimas ${limit} lecturas del sensor ${sensor}`, formatted);
  return formatted;
}

// Q2 (lecturas en un rango de fechas)
async function q2(db, opts = {}) {
  const desde = toDate(opts.desde, '2016-01-01T00:00:00Z');
  const hasta = toDate(opts.hasta, '2016-01-31T23:59:59Z');
  const limit = toInt(opts.limit, 10);

  const filter = { timestamp: { $gte: desde, $lte: hasta } };
  if (opts.tipo !== undefined) filter['medicion.tipo'] = toInt(opts.tipo);
  if (opts.site !== undefined) filter['edificio.site_id'] = toInt(opts.site);

  const res = await db
    .collection('sensor_readings')
    .find(filter, {
      projection: {
        _id: 0,
        sensor_id: 1,
        timestamp: 1,
        'edificio.site_id': 1,
        'medicion.tipo': 1,
        'medicion.valor': 1,
        'medicion.unidad': 1
      }
    })
    .sort({ timestamp: 1 })
    .limit(limit)
    .toArray();

  const formatted = res.map(d => ({
    sensor_id: d.sensor_id,
    site_id: d.edificio?.site_id,
    tipo: d.medicion?.tipo,
    valor: d.medicion?.valor,
    unidad: d.medicion?.unidad,
    timestamp: d.timestamp.toISOString()
  }));

  printResult(
    `Q2: Lecturas entre ${desde.toISOString()} y ${hasta.toISOString()}`,
    formatted
  );
  return formatted;
}

// Q3 (valores maximos y minimos por sitio y tipo de medidor)
async function q3(db, opts = {}) {
  const pipeline = [];
  if (opts.tipo !== undefined) {
    pipeline.push({ $match: { 'medicion.tipo': toInt(opts.tipo) } });
  }

  pipeline.push(
    {
      $group: {
        _id: {
          site_id: '$edificio.site_id',
          tipo: '$medicion.tipo'
        },
        unidad: { $first: '$medicion.unidad' },
        lecturas: { $sum: 1 },
        lecturaMaxima: { $max: '$medicion.valor' },
        lecturaMinima: { $min: '$medicion.valor' }
      }
    },
    {
      $project: {
        _id: 0,
        site_id: '$_id.site_id',
        tipo_medidor: '$_id.tipo',
        unidad: 1,
        lecturas: 1,
        lecturaMinima: { $round: ['$lecturaMinima', 2] },
        lecturaMaxima: { $round: ['$lecturaMaxima', 2] }
      }
    },
    { $sort: { site_id: 1, tipo_medidor: 1 } }
  );

  if (opts.limit !== undefined) {
    pipeline.push({ $limit: toInt(opts.limit, 20) });
  }

  const res = await db.collection('sensor_readings').aggregate(pipeline).toArray();
  const label =
    opts.tipo !== undefined
      ? `Q3: Máximos y mínimos por sitio (tipo=${opts.tipo})`
      : 'Q3: Máximos y mínimos por sitio y tipo de medidor';
  printResult(label, res);
  return res;
}

// Q4 (alertas por severidad, estado y tipo de medidor)
async function q4(db, opts = {}) {
  const severidad = (opts.severidad || 'CRITICAL').toUpperCase();
  const estado = opts.estado ? opts.estado.toUpperCase() : 'OPEN';
  const limit = toInt(opts.limit, 10);

  const filter = { severity: severidad };
  if (estado !== 'ALL') filter.status = estado;
  if (opts.tipo !== undefined) filter['metadata.meter_type'] = toInt(opts.tipo);
  if (opts.site !== undefined) filter.site_id = toInt(opts.site);

  const totalMatches = await db.collection('alerts').countDocuments(filter);
  const res = await db
    .collection('alerts')
    .find(filter, {
      projection: {
        _id: 1,
        sensor_id: 1,
        site_id: 1,
        severity: 1,
        status: 1,
        timestamp: 1,
        'metadata.meter_type': 1,
        'metadata.measured_value': 1,
        'metadata.threshold': 1,
        'metadata.unit': 1
      }
    })
    .sort({ timestamp: -1 })
    .limit(limit)
    .toArray();

  const formatted = res.map(d => ({
    sensor_id: d.sensor_id,
    site_id: d.site_id,
    severity: d.severity,
    status: d.status,
    tipo: d.metadata?.meter_type,
    valor: d.metadata?.measured_value,
    umbral: d.metadata?.threshold,
    unidad: d.metadata?.unit,
    timestamp: d.timestamp.toISOString()
  }));

  printResult(
    `Q4: Alertas ${severidad} (estado=${estado}, total=${totalMatches}, mostrando=${formatted.length})`,
    formatted
  );
  return formatted;
}

// Q5 (alertas activas por zona)
async function q5(db, opts = {}) {
  const match = { status: { $ne: 'RESOLVED' } };
  if (opts.severidad) match.severity = opts.severidad.toUpperCase();

  const res = await db
    .collection('alerts')
    .aggregate([
      { $match: match },
      {
        $group: {
          _id: '$site_id',
          totalActivas: { $sum: 1 },
          criticas: {
            $sum: { $cond: [{ $eq: ['$severity', 'CRITICAL'] }, 1, 0] }
          },
          altas: {
            $sum: { $cond: [{ $eq: ['$severity', 'HIGH'] }, 1, 0] }
          }
        }
      },
      {
        $project: {
          _id: 0,
          site_id: '$_id',
          totalActivas: 1,
          criticas: 1,
          altas: 1
        }
      },
      { $sort: { totalActivas: -1 } }
    ])
    .toArray();

  printResult('Q5: Alertas activas por zona (site_id)', res);
  return res;
}

// Q6 (promedio de lecturas por zona filtrado por tipo de medidor)
async function q6(db, opts = {}) {
  const tipo = opts.tipo !== undefined ? toInt(opts.tipo) : 0;

  const res = await db
    .collection('sensor_readings')
    .aggregate([
      { $match: { 'medicion.tipo': tipo } },
      {
        $group: {
          _id: '$edificio.site_id',
          unidad: { $first: '$medicion.unidad' },
          totalLecturas: { $sum: 1 },
          promedioLecturas: { $avg: '$medicion.valor' }
        }
      },
      {
        $project: {
          _id: 0,
          site_id: '$_id',
          unidad: 1,
          totalLecturas: 1,
          promedioLecturas: { $round: ['$promedioLecturas', 2] }
        }
      },
      { $sort: { promedioLecturas: -1 } }
    ])
    .toArray();

  printResult(`Q6: Promedio de lecturas por zona (tipo=${tipo})`, res);
  return res;
}

// Q7 (promedio y resumen por tipo de medidor)
async function q7(db) {
  const res = await db
    .collection('sensor_readings')
    .aggregate([
      {
        $group: {
          _id: '$medicion.tipo',
          categoria: { $first: '$medicion.atributos.categoria' },
          magnitud: { $first: '$medicion.atributos.magnitud' },
          unidad: { $first: '$medicion.unidad' },
          cantidad: { $sum: 1 },
          promedioLecturas: { $avg: '$medicion.valor' },
          maximo: { $max: '$medicion.valor' }
        }
      },
      {
        $project: {
          _id: 0,
          tipo: '$_id',
          categoria: 1,
          magnitud: 1,
          unidad: 1,
          cantidad: 1,
          promedioLecturas: { $round: ['$promedioLecturas', 2] },
          maximo: { $round: ['$maximo', 2] }
        }
      },
      { $sort: { tipo: 1 } }
    ])
    .toArray();

  printResult('Q7: Promedio y resumen por tipo de medidor', res);
  return res;
}

// Q8 (eventos agrupados por tipo y severidad)
async function q8(db) {
  const res = await db
    .collection('sensor_events')
    .aggregate([
      {
        $group: {
          _id: {
            event_type: '$event_type',
            severity: { $ifNull: ['$metadata.severity', 'N/A'] }
          },
          cantidadEventos: { $sum: 1 }
        }
      },
      {
        $project: {
          _id: 0,
          event_type: '$_id.event_type',
          severity: '$_id.severity',
          cantidadEventos: 1
        }
      },
      { $sort: { cantidadEventos: -1 } }
    ])
    .toArray();

  printResult('Q8: Eventos agrupados por tipo y severidad', res);
  return res;
}

// Q9 (edificios de cierto uso con mayor temperatura promedio)
async function q9(db, opts = {}) {
  const uso = opts.uso || 'Retail';
  const limit = toInt(opts.limit, 5);

  const res = await db
    .collection('sensor_readings')
    .aggregate([
      {
        $match: {
          'edificio.primary_use': uso,
          'clima.temperatura_aire': { $exists: true }
        }
      },
      {
        $group: {
          _id: '$edificio.building_id',
          site_id: { $first: '$edificio.site_id' },
          lecturasConClima: { $sum: 1 },
          tempAirePromedio: { $avg: '$clima.temperatura_aire' }
        }
      },
      { $sort: { tempAirePromedio: -1 } },
      { $limit: limit },
      {
        $project: {
          _id: 0,
          building_id: '$_id',
          site_id: 1,
          lecturasConClima: 1,
          tempAirePromedio: { $round: ['$tempAirePromedio', 2] }
        }
      }
    ])
    .toArray();

  printResult(`Q9: Top ${limit} edificios de uso "${uso}" por temperatura promedio`, res);
  return res;
}

// Q10 (lecturas altas en edificios grandes con proyeccion)
async function q10(db, opts = {}) {
  const tipo = toInt(opts.tipo, 0);
  const minArea = toNum(opts.minArea, 50000);
  const minValor = toNum(opts.minValor, 500);
  const limit = toInt(opts.limit, 10);

  const res = await db
    .collection('sensor_readings')
    .find(
      {
        'medicion.tipo': tipo,
        'edificio.square_feet': { $gt: minArea },
        'medicion.valor': { $gt: minValor }
      },
      {
        projection: {
          _id: 0,
          sensor_id: 1,
          timestamp: 1,
          'edificio.building_id': 1,
          'edificio.primary_use': 1,
          'edificio.square_feet': 1,
          'medicion.valor': 1,
          'medicion.unidad': 1
        }
      }
    )
    .sort({ 'medicion.valor': -1 })
    .limit(limit)
    .toArray();

  const formatted = res.map(d => ({
    sensor_id: d.sensor_id,
    building_id: d.edificio?.building_id,
    primary_use: d.edificio?.primary_use,
    square_feet: d.edificio?.square_feet,
    valor: d.medicion?.valor,
    unidad: d.medicion?.unidad,
    timestamp: d.timestamp.toISOString()
  }));

  printResult(
    `Q10: Lecturas altas (tipo=${tipo}, square_feet>${minArea}, valor>${minValor})`,
    formatted
  );
  return formatted;
}

// Consultas sobre atributos dinamicos, campos opcionales y $lookup

// D1 (cobertura de campos opcionales sin almacenar null)
async function d1(db) {
  const readings = db.collection('sensor_readings');
  const [total, conClima, conPrecipitacion, conPisos, conAnio] = await Promise.all([
    readings.countDocuments(),
    readings.countDocuments({ clima: { $exists: true } }),
    readings.countDocuments({ 'clima.precipitacion_1h': { $exists: true, $gt: 0 } }),
    readings.countDocuments({ 'edificio.floor_count': { $exists: true } }),
    readings.countDocuments({ 'edificio.year_built': { $exists: true } })
  ]);

  const pct = n => (total === 0 ? '0%' : `${((n / total) * 100).toFixed(2)}%`);

  printResult('D1: Presencia de subdocumentos y campos opcionales', [
    { atributo: 'clima (subdocumento)', presentes: conClima, ausentes: total - conClima, cobertura: pct(conClima) },
    { atributo: 'clima.precipitacion_1h > 0', presentes: conPrecipitacion, ausentes: total - conPrecipitacion, cobertura: pct(conPrecipitacion) },
    { atributo: 'edificio.floor_count', presentes: conPisos, ausentes: total - conPisos, cobertura: pct(conPisos) },
    { atributo: 'edificio.year_built', presentes: conAnio, ausentes: total - conAnio, cobertura: pct(conAnio) }
  ]);
}

// D2 (consumo filtrado por atributo dinamico medicion.atributos.magnitud)
async function d2(db, opts = {}) {
  const magnitud = opts.magnitud || 'energia_termica';

  const res = await db
    .collection('sensor_readings')
    .aggregate([
      { $match: { 'medicion.atributos.magnitud': magnitud } },
      {
        $group: {
          _id: '$medicion.atributos.categoria',
          unidad: { $first: '$medicion.unidad' },
          totalLecturas: { $sum: 1 },
          promedio: { $avg: '$medicion.valor' },
          maximo: { $max: '$medicion.valor' }
        }
      },
      {
        $project: {
          _id: 0,
          categoria: '$_id',
          unidad: 1,
          totalLecturas: 1,
          promedio: { $round: ['$promedio', 2] },
          maximo: { $round: ['$maximo', 2] }
        }
      },
      { $sort: { totalLecturas: -1 } }
    ])
    .toArray();

  printResult(`D2: Consumo por atributo dinámico (magnitud="${magnitud}")`, res);
  return res;
}

// D3 ($lookup entre alerts y sensor_catalog)
async function d3(db, opts = {}) {
  const severidad = (opts.severidad || 'CRITICAL').toUpperCase();
  const limit = toInt(opts.limit, 10);

  const res = await db
    .collection('alerts')
    .aggregate([
      { $match: { severity: severidad, status: 'OPEN' } },
      { $sort: { timestamp: -1 } },
      { $limit: limit },
      {
        $lookup: {
          from: 'sensor_catalog',
          localField: 'sensor_id',
          foreignField: 'sensor_id',
          as: 'catalogo'
        }
      },
      { $unwind: { path: '$catalogo', preserveNullAndEmptyArrays: true } },
      {
        $project: {
          _id: 0,
          sensor_id: 1,
          severity: 1,
          primary_use: { $ifNull: ['$catalogo.primary_use', 'Desconocido'] },
          square_feet: '$catalogo.square_feet',
          valor_medido: '$metadata.measured_value',
          umbral: '$metadata.threshold',
          unidad: '$metadata.unit'
        }
      }
    ])
    .toArray();

  printResult(`D3: $lookup alerts (${severidad}) con sensor_catalog`, res);
  return res;
}

// D4 (historial reciente en import_runs)
async function d4(db) {
  const res = await db
    .collection('import_runs')
    .find(
      {},
      { projection: { _id: 0, file_name: 1, processed: 1, limit_per_file: 1, status: 1, finished_at: 1 } }
    )
    .sort({ finished_at: -1 })
    .limit(10)
    .toArray();

  const formatted = res.map(d => ({
    file_name: d.file_name,
    processed: d.processed,
    limit_per_file: d.limit_per_file,
    status: d.status,
    finished_at: d.finished_at.toISOString()
  }));

  printResult('D4: Historial de importaciones (import_runs)', formatted);
  return formatted;
}

async function runDinamicas(db, opts = {}) {
  printHeader('CONSULTAS SOBRE ATRIBUTOS DINÁMICOS, CAMPOS OPCIONALES Y $lookup');
  await d1(db);
  await d2(db, opts);
  await d3(db, opts);
  await d4(db);
}

// Pruebas de rendimiento e indices con explain("executionStats")

function inspectPlanTree(node) {
  if (!node || typeof node !== 'object') return { accessStage: 'UNKNOWN', indexName: '-' };

  if (node.stage === 'IXSCAN') {
    return { accessStage: 'IXSCAN', indexName: node.indexName || '-' };
  }
  if (node.stage === 'COLLSCAN') {
    return { accessStage: 'COLLSCAN', indexName: 'NINGUNO (COLLSCAN)' };
  }

  const children = [];
  if (node.inputStage) children.push(node.inputStage);
  if (Array.isArray(node.inputStages)) children.push(...node.inputStages);
  if (node.queryPlan) children.push(node.queryPlan);

  for (const child of children) {
    const found = inspectPlanTree(child);
    if (found.accessStage !== 'UNKNOWN') return found;
  }

  return { accessStage: node.stage || 'UNKNOWN', indexName: '-' };
}

function summarizeExplain(label, collection, explainDoc) {
  const cursorStage = Array.isArray(explainDoc.stages)
    ? explainDoc.stages.find(s => s.$cursor)?.$cursor
    : null;

  const queryPlanner = cursorStage ? cursorStage.queryPlanner : explainDoc.queryPlanner;
  const execStats = cursorStage ? cursorStage.executionStats : explainDoc.executionStats;

  const planInfo = inspectPlanTree(queryPlanner?.winningPlan);

  return {
    consulta: label,
    coleccion: collection,
    escaneo: planInfo.accessStage,
    indice_usado: planInfo.indexName,
    retornados: execStats?.nReturned ?? '-',
    keys_examinadas: execStats?.totalKeysExamined ?? '-',
    docs_examinados: execStats?.totalDocsExamined ?? '-',
    tiempo_ms: execStats?.executionTimeMillis ?? '-'
  };
}

async function runExplain(db, opts = {}) {
  printHeader('PRUEBAS DE RENDIMIENTO E ÍNDICES (.explain("executionStats"))');

  const sensor = opts.sensor || 'MTR-B46-T0';
  const uso = opts.uso || 'Retail';

  const e1 = await db
    .collection('sensor_readings')
    .find({ sensor_id: sensor })
    .sort({ timestamp: -1 })
    .limit(10)
    .explain('executionStats');

  const e2 = await db
    .collection('sensor_readings')
    .find({
      timestamp: {
        $gte: new Date('2016-01-01T00:00:00Z'),
        $lte: new Date('2016-01-31T23:59:59Z')
      }
    })
    .limit(10)
    .explain('executionStats');

  const e4 = await db
    .collection('alerts')
    .find({ severity: 'CRITICAL', status: 'OPEN' })
    .sort({ timestamp: -1 })
    .limit(10)
    .explain('executionStats');

  const e9 = await db
    .collection('sensor_readings')
    .aggregate([
      {
        $match: {
          'edificio.primary_use': uso,
          'clima.temperatura_aire': { $exists: true }
        }
      },
      {
        $group: {
          _id: '$edificio.building_id',
          tempAirePromedio: { $avg: '$clima.temperatura_aire' }
        }
      },
      { $sort: { tempAirePromedio: -1 } },
      { $limit: 5 }
    ])
    .explain('executionStats');

  const e10 = await db
    .collection('sensor_readings')
    .find({
      'medicion.tipo': 0,
      'edificio.square_feet': { $gt: 50000 },
      'medicion.valor': { $gt: 500 }
    })
    .sort({ 'medicion.valor': -1 })
    .limit(10)
    .explain('executionStats');

  const eCat = await db
    .collection('sensor_catalog')
    .find({ sensor_id: sensor })
    .explain('executionStats');

  const rows = [
    summarizeExplain('Q1 (sensor + fecha)', 'sensor_readings', e1),
    summarizeExplain('Q2 (rango fechas)', 'sensor_readings', e2),
    summarizeExplain('Q4 (alertas CRITICAL)', 'alerts', e4),
    summarizeExplain(`Q9 (uso=${uso} + clima)`, 'sensor_readings', e9),
    summarizeExplain('Q10 (tipo + valor desc)', 'sensor_readings', e10),
    summarizeExplain('Catálogo por sensor_id', 'sensor_catalog', eCat)
  ];

  console.table(rows);

  const collscans = rows.filter(r => r.escaneo === 'COLLSCAN');
  if (collscans.length > 0) {
    console.log(
      '\nConsultas con COLLSCAN:',
      collscans.map(c => c.consulta).join(', ')
    );
    console.log(
      'Nota: crear el índice { timestamp: -1 } ("idx_fecha") en sensor_readings cubre Q2.'
    );
  }
}

// Ayuda y ejecucion principal

function printHelp() {
  console.log(`
SmartCity Analytics - Consultas MongoDB

Comandos:
  all         Ejecuta estadísticas, CRUD, consultas Q1-Q10, dinámicas y explain()
  stats       Conteo por colección, tamaño de BD en MB e índices
  crud        Ejecuta las operaciones CRUD sobre documentos de prueba
  q1 .. q10   Ejecuta una consulta obligatoria específica
  dinamicas   Ejecuta D1 (opcionales), D2 (dinámicos), D3 ($lookup) y D4 (import_runs)
  d1 .. d4    Ejecuta una consulta dinámica específica
  explain     Ejecuta .explain("executionStats") sobre consultas principales
  cleanup     Elimina documentos temporales crud-demo-*

Parámetros opcionales:
  --db=smartcity_analytics_final   Cambiar base de datos
  --sensor=MTR-B46-T0              Cambiar sensor (q1, crud, explain)
  --building=46                    Cambiar edificio (crud)
  --site=0                         Filtrar por zona (q2, q4)
  --desde=2016-01-01T00:00:00Z     Fecha inicial (q2)
  --hasta=2016-01-31T23:59:59Z     Fecha final (q2)
  --tipo=0                         Tipo de medidor 0..3 (q2, q3, q4, q6, q10)
  --severidad=CRITICAL             LOW | MEDIUM | HIGH | CRITICAL (q4, q5, d3)
  --estado=OPEN                    OPEN | IN_PROGRESS | RESOLVED | ALL (q4)
  --uso=Education                  Uso principal del edificio (q9, explain)
  --minArea=50000 --minValor=500   Umbrales de área y consumo (q10)
  --magnitud=energia_termica       Atributo en medicion.atributos (d2)
  --limit=10                       Límite de resultados

Ejemplos:
  node consultas_mongo.js all --db=smartcity_analytics_final
  node consultas_mongo.js q4 --severidad=CRITICAL --tipo=2 --limit=5
  node consultas_mongo.js q9 --uso=Education --limit=5
  node consultas_mongo.js q10 --tipo=1 --minArea=30000 --minValor=400
  node consultas_mongo.js explain
`);
}

async function main() {
  const { command, opts } = parseArgs(process.argv.slice(2));
  if (command === 'help' || command === '--help' || command === '-h') {
    printHelp();
    return;
  }

  const dbName = opts.db || DEFAULT_DB;
  const client = new MongoClient(MONGO_URI);

  try {
    await client.connect();
    const db = client.db(dbName);
    console.log(`Conectado a MongoDB -> Base de datos: ${dbName}`);

    const handlers = {
      stats: () => runStats(db),
      crud: () => runCrud(db, opts),
      cleanup: async () => {
        const res = await cleanupCrudDemo(db);
        console.log('Limpieza completada:', res);
      },
      q1: () => q1(db, opts),
      q2: () => q2(db, opts),
      q3: () => q3(db, opts),
      q4: () => q4(db, opts),
      q5: () => q5(db, opts),
      q6: () => q6(db, opts),
      q7: () => q7(db),
      q8: () => q8(db),
      q9: () => q9(db, opts),
      q10: () => q10(db, opts),
      dinamicas: () => runDinamicas(db, opts),
      d1: () => d1(db),
      d2: () => d2(db, opts),
      d3: () => d3(db, opts),
      d4: () => d4(db),
      explain: () => runExplain(db, opts),
      all: async () => {
        await runStats(db);
        await runCrud(db, opts);
        printHeader('CONSULTAS OBLIGATORIAS');
        await q1(db, opts);
        await q2(db, opts);
        await q3(db, opts);
        await q4(db, opts);
        await q5(db, opts);
        await q6(db, opts);
        await q7(db);
        await q8(db);
        await q9(db, opts);
        await q10(db, opts);
        await runDinamicas(db, opts);
        await runExplain(db, opts);
      }
    };

    if (!handlers[command]) {
      console.error(`Comando desconocido: "${command}". Usar "node consultas_mongo.js help".`);
      process.exitCode = 1;
      return;
    }

    await handlers[command]();
  } catch (error) {
    console.error('Error ejecutando consultas_mongo.js:', error.message);
    process.exitCode = 1;
  } finally {
    await client.close();
  }
}

if (require.main === module) main();

module.exports = {
  runStats,
  runCrud,
  q1, q2, q3, q4, q5, q6, q7, q8, q9, q10,
  d1, d2, d3, d4,
  runExplain
};