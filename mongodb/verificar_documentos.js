const { MongoClient } = require('mongodb');

// Me conecto a la misma base de datos que utilicé para las pruebas
async function verificar() {
  const client = new MongoClient('mongodb://127.0.0.1:27017');

  try {
    await client.connect();

    // Selecciono la base y la colección que quiero revisar
    const db = client.db('smartcity_analytics_final');
    const coleccion = db.collection('sensor_readings');

    // Obtengo una lectura que tenga información meteorológica
    const documento = await coleccion.findOne({
      clima: { $exists: true }
    });

    // Muestro el documento completo para revisar su estructura
    console.log(JSON.stringify(documento, null, 2));

    // Reviso cuántas lecturas contienen datos de clima
    const conClima = await coleccion.countDocuments({
      clima: { $exists: true }
    });

    console.log('Lecturas con clima:', conClima);

  } catch (error) {
    console.error('Error al verificar:', error.message);
  } finally {
    await client.close();
  }
}

verificar();
