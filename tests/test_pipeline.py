"""Testes do pipeline — ONS, Carga de Energia Verificada.

Roda sem rede e sem Spark: usa a amostra real da API
(`data/sample/carga_verificada_SECO_20261101_20261107.json`).

    python -m pytest tests/ -v
"""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src import forecast as fc  # noqa: E402
from src.quality import run_quality_checks  # noqa: E402
from src.transform_pandas import (  # noqa: E402
    complete_days,
    read_bronze_json,
    to_gold_daily,
    to_silver,
)

BASE = Path(__file__).resolve().parent.parent
SAMPLE = BASE / "data" / "sample" / "carga_verificada_SECO_20261101_20261107.json"


@pytest.fixture(scope="module")
def silver():
    raw = read_bronze_json(SAMPLE)
    return to_silver(raw)


def test_sample_tem_336_registros():
    raw = read_bronze_json(SAMPLE)
    assert len(raw) == 336  # 7 dias x 48 semi-horas, área SECO


def test_silver_tipagem_e_derivadas(silver):
    assert len(silver) == 336
    assert silver["val_cargaglobalcons"].dtype.kind == "f"
    assert silver["pct_supervisionada"].between(0, 1.5).all()
    assert set(silver["cod_areacarga"]) == {"SECO"}


def test_cdc_upsert_fica_com_a_republicacao_mais_recente():
    raw = read_bronze_json(SAMPLE)
    dup = raw.iloc[[0]].copy()
    dup["val_cargaglobalcons"] = 99999.0
    dup["din_atualizacao"] = "2026-12-31T00:00:00.000Z"
    merged = pd.concat([raw, dup], ignore_index=True)
    silver = to_silver(merged)
    assert len(silver) == 336
    row = silver[silver["din_referenciautc"] == pd.Timestamp("2026-11-01 03:30:00+00:00")]
    assert float(row["val_cargaglobalcons"].iloc[0]) == 99999.0


def test_dias_completos_sao_7(silver):
    gold = to_gold_daily(silver)
    assert len(gold) == 7
    assert set(gold["registros"]) == {48}
    assert gold["carga_global_media_mwmed"].between(20000, 60000).all()


def test_qualidade_passa_na_amostra(silver):
    report = run_quality_checks(silver)
    assert report["all_passed"], report["checks"]


def test_forecast_baseline_e_modelo():
    # Série sintética de 120 dias com sazonalidade semanal, para o
    # forecast não depender da amostra de 7 dias.
    dates = pd.date_range("2026-01-01", periods=120, freq="D")
    import numpy as np
    rng = np.random.default_rng(42)
    values = 40000 + 3000 * np.sin(2 * np.pi * dates.day_of_week / 7) + rng.normal(0, 800, 120)
    daily = pd.DataFrame({
        "cod_areacarga": "SECO",
        "dat_referencia": dates.date,
        "carga_global_media_mwmed": np.round(values, 2),
    })
    metrics = fc.evaluate(daily, test_start="2026-04-01")
    assert metrics["overall"]["modelo"]["wmape"] < metrics["overall"]["baseline_lag7"]["wmape"]
    nxt = fc.forecast_next_days(daily, horizon=7)
    assert len(nxt) == 7
    assert nxt["carga_prevista_mwmed"].between(30000, 50000).all()
