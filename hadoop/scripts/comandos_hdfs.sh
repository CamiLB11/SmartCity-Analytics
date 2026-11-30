#!/bin/bash
set -e

echo "=== 1. Crear estructura de directorios en HDFS (-mkdir) ==="
hdfs dfs -mkdir -p /smartcity/raw /smartcity/output /smartcity/pruebas

echo "=== 2. Subir los 4 CSV historicos (~1.6 GB) uno por uno (-put) ==="
for f in /data/trainM0.csv /data/trainM1.csv /data/trainM2.csv /data/trainM3.csv; do
  echo "Subiendo $f ..."
  hdfs dfs -put -f "$f" /smartcity/raw/
done

echo "=== 3. Listar archivos y verificar replicacion (-ls) ==="
hdfs dfs -ls -h /smartcity/raw

echo "=== 4. Demostrar -cat, -get y -rm con archivo temporal ==="
head -n 5 /data/trainM3.csv > /tmp/prueba_hdfs.csv
hdfs dfs -put -f /tmp/prueba_hdfs.csv /smartcity/pruebas/
hdfs dfs -cat /smartcity/pruebas/prueba_hdfs.csv
hdfs dfs -get -f /smartcity/pruebas/prueba_hdfs.csv /tmp/descargado_hdfs.csv
hdfs dfs -rm /smartcity/pruebas/prueba_hdfs.csv

echo "=== 5. Verificar bloques distribuidos en 2 nodos (fsck) ==="
hdfs fsck /smartcity/raw -files -blocks -locations