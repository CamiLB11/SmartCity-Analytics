from __future__ import annotations

import time
from pathlib import Path

import pandas as pd

from .config import get_spark_config


def list_spark_datasets() -> list[dict]:
    """Descubre automáticamente archivos o carpetas Parquet y CSV generados por Spark."""
    cfg = get_spark_config()
    base: Path = cfg["results_dir"]
    if not base.exists():
        return []

    found: list[dict] = []
    seen: set[Path] = set()

    # Directorios Parquet generados por Spark (contienen archivos part-*.parquet)
    for item in sorted(base.iterdir()):
        if item.is_dir() and any(item.glob("*.parquet")):
            found.append({"nombre": item.name, "formato": "parquet (dir)", "ruta": item})
            seen.add(item)
        elif item.is_file() and item.suffix.lower() in (".parquet", ".csv"):
            found.append({"nombre": item.stem, "formato": item.suffix.lstrip("."), "ruta": item})
            seen.add(item)

    # También busca en un nivel adicional (ej. spark/resultados/consultas/*.parquet)
    for sub in sorted(base.rglob("*.parquet")):
        parent = sub.parent
        if parent == base or parent in seen or sub in seen:
            continue
        if parent.name.startswith("part-"):
            continue
        found.append({
            "nombre": f"{parent.relative_to(base)}",
            "formato": "parquet (dir)",
            "ruta": parent,
        })
        seen.add(parent)

    return found


def check_spark_connection() -> dict:
    cfg = get_spark_config()
    t0 = time.perf_counter()
    datasets = list_spark_datasets()
    ms = round((time.perf_counter() - t0) * 1000, 2)

    if datasets:
        return {
            "ok": True,
            "motor": "Apache Spark",
            "database": str(cfg["results_dir"]),
            "latencia_ms": ms,
            "detalle": f"{len(datasets)} datasets analíticos listos (Parquet/CSV)",
        }

    return {
        "ok": False,
        "motor": "Apache Spark",
        "database": str(cfg["results_dir"]),
        "latencia_ms": ms,
        "detalle": "Pendiente: coloca los Parquet/CSV de Spark en spark/resultados/",
    }


def load_spark_dataset(nombre: str, limit: int | None = None) -> tuple[pd.DataFrame, str]:
    """Carga un dataset de resultados de Spark por nombre."""
    datasets = {d["nombre"]: d for d in list_spark_datasets()}
    if nombre not in datasets:
        raise FileNotFoundError(f"Dataset de Spark '{nombre}' no encontrado.")

    meta = datasets[nombre]
    ruta: Path = meta["ruta"]
    if ruta.is_dir() or ruta.suffix.lower() == ".parquet":
        df = pd.read_parquet(ruta)
    else:
        df = pd.read_csv(ruta)

    if limit is not None:
        df = df.head(int(limit))
    return df, f"Spark ({ruta.name})"