import sys

zonas = {}

for linea in sys.stdin:
    partes = linea.strip().split("\t")
    if len(partes) != 5:
        continue
    zona = partes[0]
    if zona not in zonas:
        zonas[zona] = [0, 0, 0, 0]

    for i in range(4):
        zonas[zona][i] += int(partes[i + 1])

for zona in sorted(zonas):
    tot, ev, high, crit = zonas[zona]
    print("{}\ttotal_lecturas={}\teventos_alto_consumo={}\thigh={}\tcritical={}".format(
        zona, tot, ev, high, crit
    ))