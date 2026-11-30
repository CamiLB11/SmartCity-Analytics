#!/bin/bash
set -e

STREAMING_JAR="/opt/hadoop-3.2.1/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar"
INPUT_RAW="/smartcity/raw"
OUT_BASE="/smartcity/output"
MR_OPTS="-D yarn.app.mapreduce.am.resource.mb=512 -D mapreduce.map.memory.mb=512 -D mapreduce.reduce.memory.mb=512"

# Periodo por defecto para Q5: todo 2016 (puedes sobreescribir con PERIODO_INICIO / PERIODO_FIN)
T_INI="${PERIODO_INICIO:-1451606400}"
T_FIN="${PERIODO_FIN:-1483228799}"

WORK="/tmp/mr_smartcity"
mkdir -p "$WORK"

# ---------- Q1: Cuantas mediciones existen por sensor ----------
cat << 'EOF' > "$WORK/q1_map.sh"
#!/bin/bash
awk -F',' '
{
  gsub(/\r/, "")
  if ($1 == "building_id" || $1 == "" || $2 == "") next
  k = "MTR-B" $1 "-T" $2
  c[k]++
}
END { for (k in c) printf "%s\t%d\n", k, c[k] }'
EOF

cat << 'EOF' > "$WORK/q1_red.sh"
#!/bin/bash
awk -F'\t' '
{ c[$1] += $2 }
END { for (k in c) printf "%s\t%d\n", k, c[k] }'
EOF

# ---------- Q2: Cual sensor produjo mayor cantidad de datos ----------
cat << 'EOF' > "$WORK/q2_map.sh"
#!/bin/bash
awk -F'\t' '
{
  gsub(/\r/, "")
  if ($1 == "" || $2 == "") next
  printf "MAX\t%s\t%d\n", $1, $2
}'
EOF

cat << 'EOF' > "$WORK/q2_red.sh"
#!/bin/bash
awk -F'\t' '
{
  s = $2; n = $3 + 0; total++
  if (n > max_n) { max_n = n; max_s = s; empates = 1; ej = s }
  else if (n == max_n) { empates++; if (empates <= 5) ej = ej ", " s }
}
END {
  printf "sensor_mayor_datos\t%s\n", max_s
  printf "cantidad_mediciones\t%d\n", max_n
  printf "total_sensores\t%d\n", total
  printf "sensores_empatados_en_maximo\t%d (%s)\n", empates, ej
}'
EOF

# ---------- Q3: Temperatura promedio historica (global y por zona) ----------
cat << 'EOF' > "$WORK/q3_map.sh"
#!/bin/bash
awk -F',' '
{
  gsub(/\r/, "")
  if ($1 == "building_id" || $9 == "") next
  if ($9 ~ /^-?[0-9]+(\.[0-9]+)?$/) {
    t = $9 + 0
    gs += t; gc++
    z = "ZONA_" $4
    zs[z] += t; zc[z]++
  }
}
END {
  if (gc > 0) printf "GLOBAL\t%.6f\t%d\n", gs, gc
  for (z in zc) printf "%s\t%.6f\t%d\n", z, zs[z], zc[z]
}'
EOF

cat << 'EOF' > "$WORK/q3_red.sh"
#!/bin/bash
awk -F'\t' '
{ s[$1] += $2; c[$1] += $3 }
END {
  for (k in c) if (c[k] > 0)
    printf "%s\tpromedio_C=%.2f\tlecturas=%d\n", k, s[k]/c[k], c[k]
}'
EOF

# ---------- Q4: Cantidad de eventos por zona (umbrales P95/P99 Sprint 1) ----------
cat << 'EOF' > "$WORK/q4_map.sh"
#!/bin/bash
awk -F',' '
BEGIN {
  p95[0]=366;     p99[0]=1139.52
  p95[1]=522.674; p99[1]=2101.56
  p95[2]=6625;    p99[2]=55125
  p95[3]=2131.9;  p99[3]=4491.83
}
{
  gsub(/\r/, "")
  if ($1 == "building_id" || $4 == "") next
  z = "site_" $4
  tot[z]++
  m = $2 + 0; v = $3 + 0
  if (m in p95) {
    if (v >= p99[m]) { crit[z]++; ev[z]++ }
    else if (v >= p95[m]) { high[z]++; ev[z]++ }
  }
}
END {
  for (z in tot) printf "%s\t%d\t%d\t%d\t%d\n", z, tot[z], ev[z]+0, high[z]+0, crit[z]+0
}'
EOF

cat << 'EOF' > "$WORK/q4_red.sh"
#!/bin/bash
awk -F'\t' '
{ tot[$1]+=$2; ev[$1]+=$3; high[$1]+=$4; crit[$1]+=$5 }
END {
  for (z in tot)
    printf "%s\ttotal_lecturas=%d\teventos_alto_consumo=%d\thigh=%d\tcritical=%d\n", z, tot[z], ev[z], high[z], crit[z]
}'
EOF

# ---------- Q5: Comportamiento de sensores en un periodo (YYYY-MM y tipo) ----------
cat << EOF > "$WORK/q5_map.sh"
#!/bin/bash
awk -F',' -v t_ini=$T_INI -v t_fin=$T_FIN '
BEGIN {
  nom[0]="0_electricidad"; nom[1]="1_agua_helada"; nom[2]="2_vapor"; nom[3]="3_agua_caliente"
}
{
  gsub(/\r/, "")
  if (\$1 == "building_id" || \$16 == "" || \$3 == "") next
  ts = \$16 + 0
  if (ts < t_ini || ts > t_fin) next
  z = int(ts / 86400) + 719468
  era = int((z >= 0 ? z : z - 146096) / 146097)
  doe = z - era * 146097
  yoe = int((doe - int(doe/1460) + int(doe/36524) - int(doe/146096)) / 365)
  y = yoe + era * 400
  doy = doe - (365*yoe + int(yoe/4) - int(yoe/100))
  mp = int((5*doy + 2) / 153)
  m = mp + (mp < 10 ? 3 : -9)
  if (m <= 2) y++
  ym = sprintf("%04d-%02d", y, m)
  mid = \$2 + 0
  mt = (mid in nom) ? nom[mid] : \$2
  k = ym "|" mt
  v = \$3 + 0
  cnt[k]++; sum[k] += v
  if (!(k in mn) || v < mn[k]) mn[k] = v
  if (!(k in mx) || v > mx[k]) mx[k] = v
}
END {
  for (k in cnt) printf "%s\t%d\t%.4f\t%.4f\t%.4f\n", k, cnt[k], sum[k], mn[k], mx[k]
}'
EOF

cat << 'EOF' > "$WORK/q5_red.sh"
#!/bin/bash
awk -F'\t' '
{
  k = $1; cnt[k]+=$2; sum[k]+=$3
  vmn = $4 + 0; vmx = $5 + 0
  if (!(k in mn) || vmn < mn[k]) mn[k] = vmn
  if (!(k in mx) || vmx > mx[k]) mx[k] = vmx
}
END {
  for (k in cnt)
    printf "%s\tlecturas=%d\tpromedio=%.2f\tmin=%.2f\tmax=%.2f\n", k, cnt[k], sum[k]/cnt[k], mn[k], mx[k]
}'
EOF

echo "=== [Q1] Mediciones por sensor ==="
hdfs dfs -rm -r -f "$OUT_BASE/q1_mediciones_por_sensor"
hadoop jar "$STREAMING_JAR" $MR_OPTS \
  -files "$WORK/q1_map.sh,$WORK/q1_red.sh" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q1_mediciones_por_sensor" \
  -mapper "bash q1_map.sh" \
  -reducer "bash q1_red.sh"
hdfs dfs -cat "$OUT_BASE/q1_mediciones_por_sensor/part-*" | sort -t$'\t' -k2 -nr | head -n 10

echo "=== [Q2] Sensor con mayor cantidad de datos ==="
hdfs dfs -rm -r -f "$OUT_BASE/q2_sensor_mas_datos"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$WORK/q2_map.sh,$WORK/q2_red.sh" \
  -input "$OUT_BASE/q1_mediciones_por_sensor" \
  -output "$OUT_BASE/q2_sensor_mas_datos" \
  -mapper "bash q2_map.sh" \
  -reducer "bash q2_red.sh"
hdfs dfs -cat "$OUT_BASE/q2_sensor_mas_datos/part-*"

echo "=== [Q3] Temperatura promedio historica ==="
hdfs dfs -rm -r -f "$OUT_BASE/q3_temperatura_promedio"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$WORK/q3_map.sh,$WORK/q3_red.sh" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q3_temperatura_promedio" \
  -mapper "bash q3_map.sh" \
  -reducer "bash q3_red.sh"
hdfs dfs -cat "$OUT_BASE/q3_temperatura_promedio/part-*" | sort

echo "=== [Q4] Cantidad de eventos por zona ==="
hdfs dfs -rm -r -f "$OUT_BASE/q4_eventos_por_zona"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$WORK/q4_map.sh,$WORK/q4_red.sh" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q4_eventos_por_zona" \
  -mapper "bash q4_map.sh" \
  -reducer "bash q4_red.sh"
hdfs dfs -cat "$OUT_BASE/q4_eventos_por_zona/part-*" | sort

echo "=== [Q5] Comportamiento de sensores por periodo ==="
hdfs dfs -rm -r -f "$OUT_BASE/q5_comportamiento_periodo"
hadoop jar "$STREAMING_JAR" $MR_OPTS -D mapreduce.job.reduces=1 \
  -files "$WORK/q5_map.sh,$WORK/q5_red.sh" \
  -input "$INPUT_RAW" \
  -output "$OUT_BASE/q5_comportamiento_periodo" \
  -mapper "bash q5_map.sh" \
  -reducer "bash q5_red.sh"
hdfs dfs -cat "$OUT_BASE/q5_comportamiento_periodo/part-*" | sort