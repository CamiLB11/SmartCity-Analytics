import sys

grupos = {}

for linea in sys.stdin:
    partes = linea.strip().split("\t")
    if len(partes) != 5:
        continue

    clave = partes[0]
    cnt = int(partes[1])
    suma = float(partes[2])
    v_min = float(partes[3])
    v_max = float(partes[4])

    if clave not in grupos:
        grupos[clave] = [cnt, suma, v_min, v_max]
    else:
        g = grupos[clave]
        g[0] += cnt
        g[1] += suma
        if v_min < g[2]:
            g[2] = v_min
        if v_max > g[3]:
            g[3] = v_max

for clave in sorted(grupos):
    cnt, suma, v_min, v_max = grupos[clave]
    promedio = suma / cnt
    print("{}\tlecturas={}\tpromedio={:.2f}\tmin={:.2f}\tmax={:.2f}".format(
        clave, cnt, promedio, v_min, v_max
    ))