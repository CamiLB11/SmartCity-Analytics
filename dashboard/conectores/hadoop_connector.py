from __future__ import annotations

import json
import re
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Literal

import pandas as pd

from .config import get_hadoop_config

HadoopSource = Literal["auto", "hdfs", "local"]

HADOOP_OUTPUTS = {
    "q1": ("q1_mediciones_por_sensor", "q1_mediciones_por_sensor.tsv"),
    "q2": ("q2_sensor_mas_datos", "q2_sensor_mas_datos.tsv"),
    "q3": ("q3_temperatura_promedio", "q3_temperatura_promedio.tsv"),
    "q4": ("q4_eventos_por_zona", "q4_eventos_por_zona.tsv"),
    "q5": ("q5_comportamiento_periodo", "q5_comportamiento_periodo.tsv"),
}


def _webhdfs_list(path: str, timeout: float = 2.5) -> list[dict] | None:
    cfg = get_hadoop_config()
    url = f"{cfg['webhdfs_url']}/webhdfs/v1{path}?op=LISTSTATUS"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return data.get("FileStatuses", {}).get("FileStatus", [])
    except Exception:
        return None


def get_hdfs_files(path: str = "/smartcity/raw") -> pd.DataFrame:
    """Lista archivos directamente en HDFS vía WebHDFS (puerto 9870)."""
    statuses = _webhdfs_list(path)
    cols = ["nombre", "tipo", "tamano_mb", "replicacion", "bloque_mb"]
    if not statuses:
        return pd.DataFrame(columns=cols)

    rows = []
    for item in statuses:
        rows.append({
            "nombre": item.get("pathSuffix", ""),
            "tipo": item.get("type", ""),
            "tamano_mb": round(item.get("length", 0) / (1024 * 1024), 2),
            "replicacion": int(item.get("replication", 0)),
            "bloque_mb": round(item.get("blockSize", 0) / (1024 * 1024), 1),
        })
    return pd.DataFrame(rows, columns=cols)


def _read_from_hdfs_docker(hdfs_subdir: str) -> str | None:
    cfg = get_hadoop_config()
    hdfs_glob = f"{cfg['hdfs_output_dir']}/{hdfs_subdir}/part-*"
    try:
        proc = subprocess.run(
            ["docker", "exec", cfg["container"], "hdfs", "dfs", "-cat", hdfs_glob],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout
    except Exception:
        pass
    return None


def _read_hadoop_raw(query_key: str, source: HadoopSource = "auto") -> tuple[str, str]:
    cfg = get_hadoop_config()
    hdfs_subdir, local_filename = HADOOP_OUTPUTS[query_key]
    local_path: Path = cfg["local_results_dir"] / local_filename

    if source in ("auto", "hdfs"):
        live_text = _read_from_hdfs_docker(hdfs_subdir)
        if live_text is not None:
            return live_text, f"HDFS en vivo ({cfg['hdfs_output_dir']}/{hdfs_subdir})"
        if source == "hdfs":
            raise RuntimeError(
                f"No se pudo leer {hdfs_subdir} desde HDFS (verifica que Docker y {cfg['container']} estén activos)."
            )

    if local_path.exists():
        return (
            local_path.read_text(encoding="utf-8-sig"),
            f"Exportado local (hadoop/resultados/{local_filename})",
        )

    raise FileNotFoundError(
        f"No se encontró salida de Hadoop ni en HDFS ni en {local_path}."
    )


def _parse_kv(parts: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in parts:
        if "=" in item:
            k, v = item.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def check_hadoop_connection() -> dict:
    cfg = get_hadoop_config()
    t0 = time.perf_counter()

    raw_files = _webhdfs_list(cfg["hdfs_raw_dir"], timeout=2.0)
    local_dir: Path = cfg["local_results_dir"]
    local_tsvs = list(local_dir.glob("q*.tsv")) if local_dir.exists() else []
    ms = round((time.perf_counter() - t0) * 1000, 2)

    if raw_files is not None:
        return {
            "ok": True,
            "motor": "Hadoop / HDFS",
            "database": cfg["webhdfs_url"],
            "latencia_ms": ms,
            "detalle": f"Clúster HDFS activo ({len(raw_files)} archivos en /smartcity/raw)",
        }

    if local_tsvs:
        return {
            "ok": True,
            "motor": "Hadoop / HDFS",
            "database": "hadoop/resultados (modo offline)",
            "latencia_ms": ms,
            "detalle": f"Docker apagado; {len(local_tsvs)} resultados .tsv listos en modo local",
        }

    return {
        "ok": False,
        "motor": "Hadoop / HDFS",
        "database": cfg["webhdfs_url"],
        "latencia_ms": ms,
        "detalle": "Sin conexión a WebHDFS ni archivos .tsv locales",
    }


def get_hadoop_q1_mediciones_sensor(
    source: HadoopSource = "auto",
    meter_type: int | None = None,
    limit: int | None = 50,
) -> tuple[pd.DataFrame, str]:
    raw, origen = _read_hadoop_raw("q1", source=source)
    rows = []
    for line in raw.splitlines():
        line = line.lstrip("\ufeff").strip()
        if not line:
            continue
        sid, cnt = line.split("\t", 1)
        m = re.match(r"^MTR-B(\d+)-T(\d+)$", sid)
        rows.append({
            "sensor_id": sid,
            "building_id": int(m.group(1)) if m else None,
            "meter_type": int(m.group(2)) if m else None,
            "mediciones": int(cnt),
        })
    df = pd.DataFrame(rows)
    if not df.empty:
        if meter_type is not None:
            df = df[df["meter_type"] == int(meter_type)]
        df = df.sort_values("mediciones", ascending=False).reset_index(drop=True)
        if limit is not None:
            df = df.head(int(limit))
    return df, origen


def get_hadoop_q2_sensor_mas_datos(source: HadoopSource = "auto") -> tuple[pd.DataFrame, str]:
    raw, origen = _read_hadoop_raw("q2", source=source)
    rows = []
    for line in raw.splitlines():
        line = line.lstrip("\ufeff").strip()
        if not line:
            continue
        k, v = line.split("\t", 1)
        rows.append({"metrica": k, "valor": v})
    return pd.DataFrame(rows), origen


def get_hadoop_q3_temperatura_promedio(
    source: HadoopSource = "auto",
    incluir_global: bool = True,
) -> tuple[pd.DataFrame, str]:
    raw, origen = _read_hadoop_raw("q3", source=source)
    rows = []
    for line in raw.splitlines():
        line = line.lstrip("\ufeff").strip()
        if not line:
            continue
        parts = line.split("\t")
        zona = parts[0]
        kv = _parse_kv(parts[1:])
        site_id = int(zona.replace("ZONA_", "")) if zona.startswith("ZONA_") else None
        rows.append({
            "zona": zona,
            "site_id": site_id,
            "nombre_zona": "Global" if site_id is None else f"Sitio {site_id}",
            "temperatura_promedio_c": float(kv["promedio_C"]),
            "lecturas": int(kv["lecturas"]),
        })
    df = pd.DataFrame(rows)
    if not df.empty:
        df["site_id"] = df["site_id"].astype("Int64")
        if not incluir_global:
            df = df[df["zona"] != "GLOBAL"].reset_index(drop=True)
    return df, origen


def get_hadoop_q4_eventos_por_zona(
    source: HadoopSource = "auto",
    site_id: int | None = None,
) -> tuple[pd.DataFrame, str]:
    raw, origen = _read_hadoop_raw("q4", source=source)
    rows = []
    for line in raw.splitlines():
        line = line.lstrip("\ufeff").strip()
        if not line:
            continue
        parts = line.split("\t")
        sid = int(parts[0].replace("site_", ""))
        kv = _parse_kv(parts[1:])
        total = int(kv["total_lecturas"])
        eventos = int(kv["eventos_alto_consumo"])
        rows.append({
            "site_id": sid,
            "nombre_zona": f"Sitio {sid}",
            "total_lecturas": total,
            "eventos_alto_consumo": eventos,
            "high": int(kv["high"]),
            "critical": int(kv["critical"]),
            "tasa_eventos_pct": round((eventos / total) * 100, 2) if total else 0.0,
        })
    df = pd.DataFrame(rows)
    if not df.empty:
        if site_id is not None:
            df = df[df["site_id"] == int(site_id)]
        df = df.sort_values("eventos_alto_consumo", ascending=False).reset_index(drop=True)
    return df, origen


def get_hadoop_q5_comportamiento_periodo(
    source: HadoopSource = "auto",
    meter_type: int | None = None,
    periodo_desde: str | None = None,
    periodo_hasta: str | None = None,
) -> tuple[pd.DataFrame, str]:
    raw, origen = _read_hadoop_raw("q5", source=source)
    rows = []
    for line in raw.splitlines():
        line = line.lstrip("\ufeff").strip()
        if not line:
            continue
        parts = line.split("\t")
        periodo, medidor_raw = parts[0].split("|", 1)
        m_code, m_name = medidor_raw.split("_", 1)
        kv = _parse_kv(parts[1:])
        rows.append({
            "periodo": periodo,
            "meter_type": int(m_code),
            "categoria": m_name.replace("_", " ").capitalize(),
            "lecturas": int(kv["lecturas"]),
            "promedio": float(kv["promedio"]),
            "minimo": float(kv["min"]),
            "maximo": float(kv["max"]),
        })
    df = pd.DataFrame(rows)
    if not df.empty:
        if meter_type is not None:
            df = df[df["meter_type"] == int(meter_type)]
        if periodo_desde:
            df = df[df["periodo"] >= periodo_desde]
        if periodo_hasta:
            df = df[df["periodo"] <= periodo_hasta]
        df = df.sort_values(["periodo", "meter_type"]).reset_index(drop=True)
    return df, origen