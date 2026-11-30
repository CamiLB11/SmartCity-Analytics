
'use strict';

const { MongoClient } = require('mongodb');

// Utilizo la misma conexión y base de datos del modelo principal
const URI = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017';
const DATABASE = process.env.DATABASE_NAME || 'smartcity_analytics_final';

async function main() {
  const client = new MongoClient(URI);

  try {
    await client.connect();

    const db = client.db(DATABASE);
    const readings = db.collection('sensor_readings');

    console.log('\n=== ANÁLISIS DE MEDICIONES ===');

    // Agrupo las lecturas por tipo de medidor para conocer
    // sus valores mínimos, máximos y promedios
    const statistics = await readings.aggregate([
      {
        $group: {
          _id: '$medicion.tipo',
          cantidad: { $sum: 1 },
          minimo: { $min: '$medicion.valor' },
          maximo: { $max: '$medicion.valor' },
          promedio: { $avg: '$medicion.valor' },
          desviacion: { $stdDevPop: '$medicion.valor' },
          unidad: { $first: '$medicion.unidad' }
        }
      },
      { $sort: { _id: 1 } }
    ]).toArray();

    console.table(statistics);


    // Calculo los percentiles por tipo de medidor
    // Así puedo definir límites diferentes para cada unidad de consumo
    const percentiles = await readings.aggregate([
    {
        $group: {
        _id: '$medicion.tipo',
        unidad: { $first: '$medicion.unidad' },
        valores: { $percentile: {
            input: '$medicion.valor',
            p: [0.95, 0.99],
            method: 'approximate'
        }}
        }
    },
    { $sort: { _id: 1 } }
    ]).toArray();

    console.log('\n=== PERCENTILES POR MEDIDOR ===');

    for (const item of percentiles) {
    console.log(
        `Medidor ${item._id} (${item.unidad}): ` +
        `P95=${item.valores[0]}, P99=${item.valores[1]}`
    );
    }


    // Compruebo cuántas alertas se generaron por severidad
    const alerts = await db.collection('alerts').aggregate([
      {
        $group: {
          _id: {
            tipo: '$metadata.meter_type',
            severidad: '$severity'
          },
          cantidad: { $sum: 1 }
        }
      },
      { $sort: { '_id.tipo': 1, '_id.severidad': 1 } }
    ]).toArray();

    console.log('\n=== ALERTAS POR SEVERIDAD ===');
    console.table(alerts);

    // Reviso el total de documentos de cada colección
    console.log('\n=== DOCUMENTOS POR COLECCIÓN ===');

    for (const name of [
      'sensor_readings',
      'sensor_events',
      'alerts',
      'sensor_catalog',
      'import_runs'
    ]) {
      const count = await db.collection(name).countDocuments();
      console.log(`${name}: ${count}`);
    }

    // Muestro un documento para comprobar su estructura
    console.log('\n=== EJEMPLO DE LECTURA ===');

    const example = await readings.findOne();
    console.log(JSON.stringify(example, null, 2));

  } catch (error) {
    console.error('Error durante el análisis:', error);
    process.exitCode = 1;
  } finally {
    await client.close();
  }
}

main();
