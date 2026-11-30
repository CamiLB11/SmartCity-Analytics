import sys

totales = {}

for linea in sys.stdin:
    partes = linea.strip().split("\t")
    if len(partes) != 2:
        continue
    sensor = partes[0]
    totales[sensor] = totales.get(sensor, 0) + int(partes[1])

for sensor, total in totales.items():
    print("{}\t{}".format(sensor, total))