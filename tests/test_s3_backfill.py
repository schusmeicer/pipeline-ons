"""Testes do backfill S3 + validação do último dia completo.

Roda sem rede (exceto o teste marcado como real, que baixa 1 ano
pequeno do bucket — use `pytest -m "not real_s3"` para pular a rede).

    python -m pytest tests/ -v
"""
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.backfill_s3 import (  # noqa: E402
    curva_url,
    normalize_curva,
    parse_s3_list_xml,
    to_curva_daily,
)
from src.quality import last_complete_day, run_quality_checks  # noqa: E402
from src.transform_pandas import read_bronze_json, to_silver  # noqa: E402

BASE = Path(__file__).resolve().parent.parent
SAMPLE = BASE / "data" / "sample" / "carga_verificada_SECO_20261101_20261107.json"

S3_LIST_XML = """<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>ons-aws-prod-opendata</Name><Prefix>dataset/carga_verificada_tm/</Prefix>
<KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>
<Contents><Key>dataset/carga_verificada_tm/</Key>
<LastModified>2023-10-15T16:09:17.000Z</LastModified><Size>0</Size></Contents>
<Contents><Key>dataset/carga_verificada_tm/DicionarioDados_Carga_Verificada.json</Key>
<LastModified>2025-10-01T19:05:48.000Z</LastModified><Size>1947</Size></Contents>
<Contents><Key>dataset/carga_verificada_tm/DicionarioDados_Carga_Verificada.pdf</Key>
<LastModified>2024-10-15T18:19:18.000Z</LastModified><Size>190241</Size></Contents>
</ListBucketResult>"""


def _silver_com_dia_parcial():
    """Silver sintética: 2 dias completos + 1 dia parcial com zeros."""
    rows = []
    for day_offset, n_valid in [(0, 48), (1, 48), (2, 10)]:
        d = date(2026, 11, 1) + timedelta(days=day_offset)
        for h in range(48):
            rows.append({
                "cod_areacarga": "SECO",
                "din_referenciautc": pd.Timestamp(d) + pd.Timedelta(minutes=30 * (h + 1)),
                "dat_referencia": d,
                "val_cargaglobalcons": 40000.0 if h < n_valid else 0.0,
            })
    return pd.DataFrame(rows)


def test_parse_s3_list_xml_encontra_so_o_dicionario():
    # Reproduz a listagem real de dataset/carga_verificada_tm/:
    # nenhum arquivo de dados, só o dicionário — o achado que
    # motivou o backfill usar a Curva de Carga em vez da Verificada.
    items = parse_s3_list_xml(S3_LIST_XML)
    assert len(items) == 3
    keys = [i["key"] for i in items]
    assert not any(k.endswith(".parquet") or k.endswith(".csv") for k in keys)
    assert any(k.endswith(".json") for k in keys)


def test_curva_url_por_ano():
    assert curva_url(2025) == (
        "https://ons-aws-prod-opendata.s3.amazonaws.com/"
        "dataset/curva-carga-ho/CURVA_CARGA_2025.parquet"
    )


def test_normalize_curva_mapeia_SE_para_SECO():
    df = pd.DataFrame({
        "id_subsistema": ["SE", "N"],
        "nom_subsistema": ["SUDESTE/CENTRO-OESTE", "NORTE"],
        "din_instante": pd.to_datetime(["2025-01-01 00:00", "2025-01-01 01:00"]),
        "val_cargaenergiahomwmed": [40000.0, 7000.0],
    })
    out = normalize_curva(df)
    # normalize ordena por área e instante: N vem antes de SECO.
    assert list(out["cod_areacarga"]) == ["N", "SECO"]
    assert list(out["val_carga_media_mwmed"]) == [7000.0, 40000.0]
    assert str(out["dat_referencia"].iloc[0]) == "2025-01-01"


def test_last_complete_day_ignora_dia_parcial_com_zeros():
    lcd = last_complete_day(_silver_com_dia_parcial())
    assert lcd["SECO"]["last_complete_day"] == "2026-11-02"
    assert lcd["SECO"]["complete_days"] == 2
    assert lcd["SECO"]["incomplete_trailing_days"] == [
        {"date": "2026-11-03", "valid_hours": 10, "total_rows": 48}
    ]


def test_last_complete_day_sem_dia_completo():
    df = _silver_com_dia_parcial()
    df = df[df["dat_referencia"] == date(2026, 11, 3)]  # só o parcial
    lcd = last_complete_day(df)
    assert lcd["SECO"]["last_complete_day"] is None
    assert lcd["SECO"]["complete_days"] == 0


def test_curva_daily_exige_24_horas():
    rows = []
    for day, n in [(date(2025, 1, 1), 24), (date(2025, 1, 2), 23)]:
        for h in range(n):
            rows.append({
                "cod_areacarga": "SECO",
                "din_referenciautc": pd.Timestamp(day) + pd.Timedelta(hours=h),
                "dat_referencia": day,
                "val_carga_media_mwmed": 40000.0,
                "ano": 2025, "mes": 1, "hora": h,
            })
    gold = to_curva_daily(pd.DataFrame(rows))
    assert len(gold) == 1
    assert str(gold["dat_referencia"].iloc[0]) == "2025-01-01"
    assert int(gold["registros"].iloc[0]) == 24


def test_qualidade_agora_tem_9_checks_e_ultimo_dia_completo():
    silver = to_silver(read_bronze_json(SAMPLE))
    report = run_quality_checks(silver)
    assert report["total_checks"] == 9
    assert report["all_passed"], report["checks"]
    assert report["checks"]["ultimo_dia_completo_por_area"]["passed"]
    assert report["last_complete_day"]["SECO"]["last_complete_day"] == "2026-11-07"
    assert report["last_complete_day"]["SECO"]["complete_days"] == 7


def test_backfill_marcador_evita_segunda_execucao(tmp_path, monkeypatch):
    """O backfill é idempotente: com marcador, não baixa de novo."""
    from src import backfill_s3 as bf

    calls = []

    def fake_download(url):
        calls.append(url)
        return b"fake-parquet-bytes"

    # list_curva_files real seria rede: stub para 1 ano.
    monkeypatch.setattr(bf, "list_curva_files", lambda years: [
        {"year": 2025, "key": "dataset/curva-carga-ho/CURVA_CARGA_2025.parquet",
         "size": 18, "last_modified": "2026-01-31T22:01:29.000Z",
         "url": "https://example.invalid/CURVA_CARGA_2025.parquet"},
    ])
    bronze = tmp_path / "bronze"
    state = tmp_path / "state" / "backfill_s3.json"
    r1 = bf.backfill_curva([2025], bronze_dir=bronze, state_file=state,
                           download_fn=fake_download)
    assert not r1["skipped"] and len(calls) == 1
    assert (bronze / "ano=2025" / "CURVA_CARGA_2025.parquet").exists()
    assert (bronze / "ano=2025" / "_manifest_2025.json").exists()
    r2 = bf.backfill_curva([2025], bronze_dir=bronze, state_file=state,
                           download_fn=fake_download)
    assert r2["skipped"] and len(calls) == 1  # não baixou de novo
    r3 = bf.backfill_curva([2025], force=True, bronze_dir=bronze,
                           state_file=state, download_fn=fake_download)
    assert not r3["skipped"] and len(calls) == 2


@pytest.mark.real_s3
def test_backfill_real_um_ano_pequeno(tmp_path):
    """Baixa de verdade 1 Parquet anual da Curva de Carga (2025).

    Verificado 2026-12-04: 383.346 bytes, 35.040 linhas, 4 áreas,
    2025-01-01 a 2025-12-31, sem zeros. Pule com -m "not real_s3".
    """
    from src import backfill_s3 as bf

    bronze = tmp_path / "bronze"
    state = tmp_path / "state" / "backfill_s3.json"
    result = bf.backfill_curva([2025], bronze_dir=bronze, state_file=state)
    assert not result["skipped"]
    tables = bf.build_curva_tables(bronze_dir=bronze)
    assert tables["silver_rows"] == 35040
    assert tables["gold_rows"] == 365 * 4
