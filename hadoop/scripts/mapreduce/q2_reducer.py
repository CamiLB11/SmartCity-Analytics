import sys

max_sensor = ""
max_cantidad = -1
total_sensores = 0
empates = 0
ejemplos = []

for linea in sys.stdin:
    partes = linea.strip().split("\t")
    if len(partes) != 3:
        continue
    sensor = partes[1]
    cantidad = int(partes[2])
    total_sensores += 1

    if cantidad > max_cantidad:
        max_cantidad = cantidad
        max_sensor = sensor
        empates = 1
        ejemplos = [sensor]
    elif cantidad == max_cantidad:
        empates += 1
        if len(ejemplos) < 5:
            ejemplos.append(sensor)

print("sensor_mayor_datos\t{}".format(max_sensor))
print("cantidad_mediciones\t{}".format(max_cantidad))
print("total_sensores\t{}".format(total_sensores))
print("sensores_empatados_en_maximo\t{} ({})".format(empates, ", ".join(ejemplos)))