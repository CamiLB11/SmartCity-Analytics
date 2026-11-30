import sys

P95 = {0: 366.0, 1: 522.674, 2: 6625.0, 3: 2131.9}
P99 = {0: 1139.52, 1: 2101.56, 2: 55125.0, 3: 4491.83}

# Por cada zona guardamos: [total_lecturas, total_eventos, high, critical]
zonas = {}

for linea in sys.stdin:
    partes = linea.strip().split(",")
    if len(partes) < 4 or partes[0] == "building_id" or not partes[3]:
        continue

    zona = "site_" + partes[3]
    if zona not in zonas:
        zonas[zona] = [0, 0, 0, 0]

    zonas[zona][0] += 1

    try:
        medidor = int(partes[1])
        lectura = float(partes[2])
    except ValueError:
        continue

    if medidor in P95:
        if lectura >= P99[medidor]:
            zonas[zona][1] += 1
            zonas[zona][3] += 1
        elif lectura >= P95[medidor]:
            zonas[zona][1] += 1
            zonas[zona][2] += 1

for zona, datos in zonas.items():
    print("{}\t{}\t{}\t{}\t{}".format(zona, datos[0], datos[1], datos[2], datos[3]))