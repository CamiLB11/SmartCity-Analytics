import sys

sumas = {}
conteos = {}

for linea in sys.stdin:
    partes = linea.strip().split("\t")
    if len(partes) != 3:
        continue
    clave = partes[0]
    sumas[clave] = sumas.get(clave, 0.0) + float(partes[1])
    conteos[clave] = conteos.get(clave, 0) + int(partes[2])

for clave in sorted(conteos):
    promedio = sumas[clave] / conteos[clave]
    print("{}\tpromedio_C={:.2f}\tlecturas={}".format(clave, promedio, conteos[clave]))