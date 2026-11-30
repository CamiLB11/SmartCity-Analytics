import os
import sys
from datetime import datetime

T_INI = int(os.environ.get("PERIODO_INICIO", "1451606400"))
T_FIN = int(os.environ.get("PERIODO_FIN", "1483228799"))

NOMBRES_MEDIDOR = {
    "0": "0_electricidad",
    "1": "1_agua_helada",
    "2": "2_vapor",
    "3": "3_agua_caliente",
}

cache_mes = {}
# Por cada clave "YYYY-MM|medidor" guardamos: [conteo, suma, minimo, maximo]
grupos = {}

for linea in sys.stdin:
    partes = linea.strip().split(",")
    if len(partes) < 16 or partes[0] == "building_id" or not partes[15] or not partes[2]:
        continue

    try:
        ts = int(float(partes[15]))
        valor = float(partes[2])
    except ValueError:
        continue

    if ts < T_INI or ts > T_FIN:
        continue

    mes = cache_mes.get(ts)
    if mes is None:
        mes = datetime.utcfromtimestamp(ts).strftime("%Y-%m")
        cache_mes[ts] = mes

    tipo = NOMBRES_MEDIDOR.get(partes[1], partes[1])
    clave = "{}|{}".format(mes, tipo)

    if clave not in grupos:
        grupos[clave] = [1, valor, valor, valor]
    else:
        g = grupos[clave]
        g[0] += 1
        g[1] += valor
        if valor < g[2]:
            g[2] = valor
        if valor > g[3]:
            g[3] = valor

for clave, g in grupos.items():
    print("{}\t{}\t{:.4f}\t{:.4f}\t{:.4f}".format(clave, g[0], g[1], g[2], g[3]))