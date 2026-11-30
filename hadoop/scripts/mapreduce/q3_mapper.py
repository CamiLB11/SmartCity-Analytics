import sys

sumas = {}
conteos = {}

for linea in sys.stdin:
    partes = linea.strip().split(",")
    if len(partes) < 9 or partes[0] == "building_id" or not partes[8]:
        continue
    try:
        temp = float(partes[8])
    except ValueError:
        continue

    sumas["GLOBAL"] = sumas.get("GLOBAL", 0.0) + temp
    conteos["GLOBAL"] = conteos.get("GLOBAL", 0) + 1

    zona = "ZONA_" + partes[3]
    sumas[zona] = sumas.get(zona, 0.0) + temp
    conteos[zona] = conteos.get(zona, 0) + 1

for clave in conteos:
    print("{}\t{:.6f}\t{}".format(clave, sumas[clave], conteos[clave]))