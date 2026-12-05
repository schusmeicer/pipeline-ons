"""Ingestão (camada Bronze) — ONS, Carga de Energia Verificada.

A API da ONS não exige login, mas impõe limite de 3 meses por chamada:
a ingestão quebra a janela pedida em blocos trimestrais e grava um
arquivo JSON bruto por área + trimestre, mais um manifesto com
proveniência (URL, registros, SHA-256, data de download).

CDC/incremental: o arquivo `state/watermark.json` guarda, por área,
a maior `din_referenciautc` já processada. Em modo incremental o
pipeline só busca a janela a partir do watermark. Como a ONS republica
dados com consistência recorrente, a Silver faz upsert pela chave
(cod_areacarga, din_referenciautc) mantendo o maior din_atualizacao.

Uso:
    python -m src.ingest --start 2025-01-01 --end 2026-11-30
    python -m src.ingest --start 2026-11-01 --end 2026-11-30 --areas SECO NE
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

from src.config import (
    API_BASE_URL,
    API_ENDPOINT,
    API_MAX_MONTHS_PER_CALL,
    AREAS,
    DATASET_ID,
)

BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = BASE_DIR / "data_lake" / "bronze" / DATASET_ID
STATE_DIR = BASE_DIR / "state"


def _parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def _add_months(d: date, months: int) -> date:
    """Soma `months` meses a `d`, ajustando fim de mês (versão da main).

    NOTA: existe uma branch separada, refactor/use-relativedelta, que
    troca esta implementação manual por dateutil.relativedelta. Esta
    branch (feature/s3-backfill) foi baseada na main e NÃO incorpora
    aquela refatoração — quando ela for mergeada, este trecho muda
    junto; não resolver o conflito mergeando a outra branch aqui.
    """
    month = d.month - 1 + months
    year = d.year + month // 12
    month = month % 12 + 1
    day = min(d.day, [31, 29 if year % 4 == 0 and (year % 100 != 0 or year % 400 == 0) else 28,
                      31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1])
    return date(year, month, day)


def split_windows(start: date, end: date, max_months: int = API_MAX_MONTHS_PER_CALL):
    """Quebra [start, end] em janelas de no máximo `max_months` meses."""
    windows, cur = [], start
    while cur <= end:
        nxt = _add_months(cur, max_months)
        window_end = min(nxt - timedelta(days=1), end)
        windows.append((cur, window_end))
        cur = window_end + timedelta(days=1)
    return windows


def fetch_window(area: str, start: date, end: date) -> list[dict]:
    """Uma chamada à API (máx. 3 meses). Retorna a lista de registros."""
    url = f"{API_BASE_URL}{API_ENDPOINT}"
    params = {"dat_inicio": start.isoformat(), "dat_fim": end.isoformat(),
              "cod_areacarga": area}
    resp = requests.get(url, params=params, timeout=120)
    if resp.status_code == 404:
        return []
    resp.raise_for_status()
    data = resp.json()
    if not isinstance(data, list):
        raise ValueError(f"Resposta inesperada da API: {type(data)}")
    return data


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def ingest_area(area: str, start: date, end: date,
                bronze_dir: Path = BRONZE_DIR) -> list[dict]:
    """Ingere uma área no período; grava Bronze + manifesto por janela."""
    manifests = []
    for w_start, w_end in split_windows(start, end):
        records = fetch_window(area, w_start, w_end)
        dest_dir = bronze_dir / f"area={area}" / f"ano={w_start.year}"
        dest_dir.mkdir(parents=True, exist_ok=True)
        fname = f"carga_verificada_{area}_{w_start:%Y%m%d}_{w_end:%Y%m%d}.json"
        dest = dest_dir / fname
        raw = json.dumps(records, ensure_ascii=False).encode("utf-8")
        dest.write_bytes(raw)
        manifest = {
            "dataset": DATASET_ID,
            "area": area,
            "window_start": w_start.isoformat(),
            "window_end": w_end.isoformat(),
            "source_url": f"{API_BASE_URL}{API_ENDPOINT}"
                          f"?dat_inicio={w_start}&dat_fim={w_end}&cod_areacarga={area}",
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
            "file": str(dest.relative_to(BASE_DIR)),
            "bytes": len(raw),
            "sha256": _sha256_bytes(raw),
            "records": len(records),
        }
        (dest_dir / f"_manifest_{area}_{w_start:%Y%m%d}.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        print(f"[ingest] {area} {w_start}..{w_end}: {len(records)} registros "
              f"-> {dest.relative_to(BASE_DIR)}", file=sys.stderr)
        manifests.append(manifest)
    return manifests


def load_watermark(state_dir: Path = STATE_DIR) -> dict:
    f = state_dir / "watermark.json"
    return json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}


def save_watermark(watermark: dict, state_dir: Path = STATE_DIR) -> None:
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / "watermark.json").write_text(
        json.dumps(watermark, indent=2, ensure_ascii=False), encoding="utf-8"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestão Bronze — ONS Carga Verificada")
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end", default="2026-11-30")
    parser.add_argument("--areas", nargs="+", default=list(AREAS))
    args = parser.parse_args()
    start, end = _parse_date(args.start), _parse_date(args.end)
    watermark = load_watermark()
    for area in args.areas:
        ingest_area(area, start, end)
        watermark[area] = end.isoformat()
    save_watermark(watermark)
    print(f"[ingest] watermark atualizado: {watermark}")


if __name__ == "__main__":
    main()
