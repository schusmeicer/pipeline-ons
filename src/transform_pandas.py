"""Transformações Bronze → Silver → Gold (motor pandas).

Motor de referência que roda em qualquer máquina sem Java/Spark.
A lógica é idêntica à de `transform_spark.py`.

Silver: tipos, upsert pela chave (fica o maior din_atualizacao),
colunas derivadas, partição ano/mês.
Gold: agregados diários por área — base da previsão e de BI.
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.config import KEY_COLUMNS
from src.schema import HALF_HOURS_PER_DAY, SILVER_COLUMNS, VALUE_COLUMNS

BASE_DIR = Path(__file__).resolve().parent.parent


def read_bronze_json(path: str | Path) -> pd.DataFrame:
    """Lê um arquivo JSON bruto da Bronze (lista de registros da API)."""
    with open(path, encoding="utf-8") as f:
        records = json.load(f)
    return pd.DataFrame(records)


def to_silver(df: pd.DataFrame) -> pd.DataFrame:
    """Bronze → Silver. Recebe registros brutos da API e devolve tipado."""
    df = df.copy()
    df["cod_areacarga"] = df["cod_areacarga"].astype(str).str.strip()
    df["din_atualizacao"] = pd.to_datetime(df["din_atualizacao"], utc=True, errors="coerce")
    df["din_referenciautc"] = pd.to_datetime(df["din_referenciautc"], utc=True, errors="coerce")
    df["dat_referencia"] = pd.to_datetime(df["dat_referencia"], errors="coerce").dt.date
    for col in VALUE_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["cod_areacarga", "din_referenciautc"])
    # CDC/upsert: mesma semi-hora republicada → fica a versão mais recente.
    df = df.sort_values("din_atualizacao")
    df = df.drop_duplicates(subset=KEY_COLUMNS, keep="last")
    df["ano"] = df["din_referenciautc"].dt.year
    df["mes"] = df["din_referenciautc"].dt.month
    df["hora"] = df["din_referenciautc"].dt.hour
    df["minuto"] = df["din_referenciautc"].dt.minute
    df["pct_mmgd"] = (df["val_cargammgd"] / df["val_cargaglobal"]).round(4)
    df["pct_supervisionada"] = (df["val_cargasupervisionada"] / df["val_cargaglobal"]).round(4)
    df["val_carga_liquida_mmgd"] = df["val_cargaglobalsmmgd"]
    return df[SILVER_COLUMNS].sort_values(KEY_COLUMNS).reset_index(drop=True)


def complete_days(silver: pd.DataFrame) -> pd.DataFrame:
    """Dias completos: 48 semi-horas com carga consistida > 0.

    O dia corrente da ONS vem parcial (zeros nas semi-horas ainda não
    publicadas) e é excluído do Gold e do forecast.
    """
    daily = (
        silver[silver["val_cargaglobalcons"] > 0]
        .groupby(["cod_areacarga", "dat_referencia"], as_index=False)
        .agg(horas_validas=("din_referenciautc", "count"))
    )
    complete = daily[daily["horas_validas"] == HALF_HOURS_PER_DAY][
        ["cod_areacarga", "dat_referencia"]
    ]
    return silver.merge(complete, on=["cod_areacarga", "dat_referencia"], how="inner")


def to_gold_daily(silver: pd.DataFrame) -> pd.DataFrame:
    """Gold: carga diária por área (só dias completos)."""
    df = complete_days(silver)
    g = (
        df.groupby(["cod_areacarga", "dat_referencia"], as_index=False)
        .agg(
            carga_global_media_mwmed=("val_cargaglobalcons", "mean"),
            carga_global_max_mwmed=("val_cargaglobalcons", "max"),
            carga_global_min_mwmed=("val_cargaglobalcons", "min"),
            carga_mmgd_media_mwmed=("val_cargammgd", "mean"),
            pct_mmgd_medio=("pct_mmgd", "mean"),
            pct_supervisionada_medio=("pct_supervisionada", "mean"),
            consistencia_total_mwmed=("val_consistencia", "sum"),
            registros=("din_referenciautc", "count"),
        )
        .round(2)
    )
    return g.sort_values(["cod_areacarga", "dat_referencia"]).reset_index(drop=True)


def write_parquet(df: pd.DataFrame, path: str | Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
