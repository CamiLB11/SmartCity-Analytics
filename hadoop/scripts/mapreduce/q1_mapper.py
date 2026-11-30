import sys

conteo = {}

for linea in sys.stdin:
    partes = linea.strip().split(",")
    if len(partes) < 2 or partes[0] == "building_id" or not partes[0]:
        continue
    sensor = "MTR-B{}-T{}".format(partes[0], partes[1])
    conteo[sensor] = conteo.get(sensor, 0) + 1

for sensor, cantidad in conteo.items():
    print("{}\t{}".format(sensor, cantidad))