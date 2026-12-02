from conectores import (
    check_connections,
    get_alertas,
    get_edificios,
    get_mediciones,
    get_sensores,
    get_ubicaciones,
)

print("=== ESTADO DE CONEXIONES ===")
for st in check_connections():
    print(st)

print("\n=== UBICACIONES (PostgreSQL) ===")
df_u = get_ubicaciones(motor="postgres")
print(df_u.dtypes)
print(df_u.head(5))

print("\n=== EDIFICIOS (PostgreSQL) ===")
df_e = get_edificios()
print(df_e.dtypes)
print(df_e.head(5))

print("\n=== SENSORES (PostgreSQL) ===")
df_s = get_sensores(motor="postgres", limit=5)
print(df_s.dtypes)
print(df_s)

print("\n=== MEDICIONES (MongoDB) ===")
df_m = get_mediciones(motor="mongo", meter_type=0, limit=5)
print(df_m.dtypes)
print(df_m)

print("\n=== ALERTAS CRITICAL (MongoDB) ===")
df_a = get_alertas(severity="CRITICAL", status="OPEN", limit=5)
print(df_a.dtypes)
print(df_a)