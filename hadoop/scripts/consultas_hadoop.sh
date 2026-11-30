#!/bin/bash
set -e

STREAMING_JAR="/opt/hadoop-3.2.1/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar"
MR_DIR="/scripts/mapreduce"
INPUT_RAW="/smartcity/raw"
OUT_BASE="/smartcity/output"
MR_OPTS="-D yarn.app.mapreduce.am.resource.mb=512 -D mapreduce.map.memory.mb=512 -D mapreduce.reduce.memory.mb=512"

T_INI="${PERIODO_INICIO:-1451606400}"
T_FIN="${PERIODO_FIN:-1483228799}"

echo "=== [Q1] Mediciones por sensor ==="
hdfs dfs -rm -r -f "$OUT_BASE/q1_mediciones_por_sensor"
hadoop jar "$STREAMING_JAR" $MR_OPTS \
  -files "$MR_DIR/q1_mapper.py,$MR_DIR/q1_reducer.py" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q1_mediciones_por_sensor" \
  -mapper "python3 q1_mapper.py" \
  -reducer "python3 q1_reducer.py"
hdfs dfs -cat "$OUT_BASE/q1_mediciones_por_sensor/part-*" | sort -t$'\t' -k2 -nr | head -n 10

echo "=== [Q2] Sensor con mayor cantidad de datos ==="
hdfs dfs -rm -r -f "$OUT_BASE/q2_sensor_mas_datos"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$MR_DIR/q2_mapper.py,$MR_DIR/q2_reducer.py" \
  -input "$OUT_BASE/q1_mediciones_por_sensor" \
  -output "$OUT_BASE/q2_sensor_mas_datos" \
  -mapper "python3 q2_mapper.py" \
  -reducer "python3 q2_reducer.py"
hdfs dfs -cat "$OUT_BASE/q2_sensor_mas_datos/part-*"

echo "=== [Q3] Temperatura promedio historica ==="
hdfs dfs -rm -r -f "$OUT_BASE/q3_temperatura_promedio"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$MR_DIR/q3_mapper.py,$MR_DIR/q3_reducer.py" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q3_temperatura_promedio" \
  -mapper "python3 q3_mapper.py" \
  -reducer "python3 q3_reducer.py"
hdfs dfs -cat "$OUT_BASE/q3_temperatura_promedio/part-*"

echo "=== [Q4] Cantidad de eventos por zona ==="
hdfs dfs -rm -r -f "$OUT_BASE/q4_eventos_por_zona"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$MR_DIR/q4_mapper.py,$MR_DIR/q4_reducer.py" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q4_eventos_por_zona" \
  -mapper "python3 q4_mapper.py" \
  -reducer "python3 q4_reducer.py"
hdfs dfs -cat "$OUT_BASE/q4_eventos_por_zona/part-*"

echo "=== [Q5] Comportamiento de sensores por periodo ==="
hdfs dfs -rm -r -f "$OUT_BASE/q5_comportamiento_periodo"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$MR_DIR/q5_mapper.py,$MR_DIR/q5_reducer.py" \
  -cmdenv "PERIODO_INICIO=$T_INI" -cmdenv "PERIODO_FIN=$T_FIN" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q5_comportamiento_periodo" \
  -mapper "python3 q5_mapper.py" \
  -reducer "python3 q5_reducer.py"
hdfs dfs -cat "$OUT_BASE/q5_comportamiento_periodo/part-*"