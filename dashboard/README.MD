# Dashboard e Integración Multi-Motor — SmartCity Analytics

Capa de conectores en Python (`dashboard/conectores/`), módulo interactivo de consultas multi-motor en Streamlit (`dashboard/pages/2_Consultas_MultiMotor.py`) y suite de benchmarking comparativo (`dashboard/benchmark_motores.py`) para los 4 motores del proyecto: **PostgreSQL**, **MongoDB**, **Hadoop/HDFS** y **Apache Spark**.

## Requisitos previos
- Python 3.11+
- PostgreSQL local con el esquema `smartcity` cargado (`postgresql/`).
- MongoDB local con la base `smartcity_analytics_final` cargada (`mongodb/`).
- *(Opcional)* Clúster Docker de Hadoop activo (`hadoop/`); si está apagado, el conector usa automáticamente `hadoop/resultados/*.tsv`.
- *(Opcional)* Resultados Parquet/CSV de Apache Spark en `spark/resultados/`.

## Configuración rápida
1. Copiar `dashboard/.env.example` como `dashboard/.env` y colocar las credenciales locales (`PG_DB`, `PG_USER`, `PG_PASSWORD`, `MONGO_URI`, `MONGO_DB`). **Nunca subir `.env` al repositorio.**
2. Desde `dashboard/` en PowerShell:

```powershell
.\iniciar_dashboard.ps1