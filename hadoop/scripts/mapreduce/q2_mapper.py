import sys

for linea in sys.stdin:
    partes = linea.strip().split("\t")
    if len(partes) != 2:
        continue
    print("MAX\t{}\t{}".format(partes[0], partes[1]))