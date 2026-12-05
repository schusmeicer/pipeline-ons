"""Backfill histórico via bucket S3 público da ONS — UMA VEZ.

ACHADO VERIFICADO (2026-12-04, sem login):
- O prefixo `dataset/carga_verificada_tm/` NÃO tem histórico em
  arquivo: a listagem S3 (ListBucketResult) retorna só 3 objetos —
  o marcador do prefixo, o dicionário JSON (1.947 bytes) e o
  dicionário PDF. O CKAN (`package_show?id=carga-energia-verificada`)
  confirma 3 recursos: dicionário PDF, API e dicionário JSON.
- O histórico em arquivo existe para um dataset RELACIONADO, a
  **Curva de Carga horária** (`dataset/curva-carga-ho/`): um Parquet
  por ano, `CURVA_CARGA_2000.parquet` .. `CURVA_CARGA_2026.parquet`
  (27 arquivos, 12,5 MB no total, só os Parquet), atualizado
  diariamente — o arquivo de 2026 vai até 2026-12-03 23:00 (UTC),
  sem zeros no último dia. Colunas: `id_subsistema`,
  `nom_subsistema`, `din_instante`, `val_cargaenergiahomwmed`
  (carga total horária, MWmed). Não há parcelas nem consistência.

Por isso o backfill NÃO mistura esses dados na Silver da Carga
Verificada (que espera 11 colunas semi-horárias da API): ele cria
uma linhagem separada, com o mesmo particionamento Bronze/Silver/
Gold, para servir de série histórica longa (2000–2026) e de
referência para o forecast. O código de área `SE` do S3 é mapeado
para `SECO`, o código usado pela API.

Fluxo pretendido:
  1. UMA VEZ:  python -m src.run_pipeline --source s3-backfill --backfill-once
  2. DEPOIS:   python -m src.run_pipeline --engine pandas --start ... --end ...
               (incremental via API, como antes)

O backfill grava `state/backfill_s3.json`; uma segunda execução sem
`--force-backfill` não baixa nada de novo (idempotente).
"""
from __future__ import annotations

import hashlib
import json
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from src.config import (
    S3_AREA_MAP,
    S3_BASE_URL,
    S3_CURVA_DATASET_ID,
    S3_CURVA_FILE_TEMPLATE,
    S3_CURVA_PREFIX,
    S3_CURVA_YEARS,
    S3_HOURS_PER_DAY,
)

BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = BASE_DIR / "data_lake" / "bronze" / S3_CURVA_DATASET_ID
SILVER_PATH = BASE_DIR / "data_lake" / "silver" / S3_CURVA_DATASET_ID / "silver.parquet"
GOLD_PATH = BASE_DIR / "data_lake" / "gold" / "curva_carga_diaria.parquet"
STATE_FILE = BASE_DIR / "state" / "backfill_s3.json"

_S3_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"


def curva_url(year: int) -> str:
    """URL pública do Parquet anual da Curva de Carga."""
    return f"{S3_BASE_URL}/{S3_CURVA_PREFIX}{S3_CURVA_FILE_TEMPLATE.format(year=year)}"


def parse_s3_list_xml(xml_text: str) -> list[dict]:
    """Extrai [{key, size, last_modified}] de um ListBucketResult (XML S3)."""
    root = ET.fromstring(xml_text)
    out = []
    for c in root.findall(f"{_S3_NS}Contents"):
        out.append({
            "key": c.findtext(f"{_S3_NS}Key"),
            "size": int(c.findtext(f"{_S3_NS}Size") or 0),
            "last_modified": c.findtext(f"{_S3_NS}LastModified"),
        })
    return out


def list_curva_files(years: list[int] | None = None) -> list[dict]:
    """Lista os Parquet anuais da Curva de Carga no bucket (sem login).

    Faz paginação com continuation-token. Retorna um item por ano,
    com key, size, last_modified e url. Anos sem arquivo no bucket
    são ignorados (não inventados).
    """
    if years is None:
        years = list(range(S3_CURVA_YEARS[0], S3_CURVA_YEARS[1] + 1))
    wanted = {
        f"{S3_CURVA_PREFIX}{S3_CURVA_FILE_TEMPLATE.format(year=y)}": y
        for y in years
    }
    found: dict[int, dict] = {}
    token: str | None = None
    while True:
        qs = {
            "list-type": "2",
            "prefix": S3_CURVA_PREFIX,
            "max-keys": "1000",
        }
        if token:
            qs["continuation-token"] = token
        url = f"{S3_BASE_URL}/?{urllib.parse.urlencode(qs)}"
        with urllib.request.urlopen(url, timeout=60) as r:
            root = ET.fromstring(r.read().decode("utf-8"))
        for item in parse_s3_list_xml(ET.tostring(root, encoding="unicode")):
            if item["key"] in wanted:
                found[wanted[item["key"]]] = {
                    **item,
                    "year": wanted[item["key"]],
                    "url": f"{S3_BASE_URL}/{item['key']}",
                }
        if root.findtext(f"{_S3_NS}IsTruncated") != "true":
            break
        token = root.findtext(f"{_S3_NS}NextContinuationToken")
        if not token:
            break
    return [found[y] for y in sorted(found)]


def _rel(path: Path) -> str:
    """Caminho relativo à raiz do projeto, ou absoluto se fora dela."""
    try:
        return str(path.relative_to(BASE_DIR))
    except ValueError:
        return str(path)


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def normalize_curva(df: pd.DataFrame) -> pd.DataFrame:
    """Normaliza a Curva de Carga para o vocabulário do pipeline.

    - `id_subsistema` SE -> SECO (código da API), demais iguais;
    - `din_instante` -> `din_referenciautc` (UTC) e `dat_referencia`;
    - `val_cargaenergiahomwmed` -> `val_carga_media_mwmed`.
    """
    out = pd.DataFrame({
        "cod_areacarga": df["id_subsistema"].astype(str).str.strip().map(
            lambda c: S3_AREA_MAP.get(c, c)
        ),
        "din_referenciautc": pd.to_datetime(df["din_instante"], utc=True),
        "val_carga_media_mwmed": pd.to_numeric(df["val_cargaenergiahomwmed"], errors="coerce"),
    })
    out["dat_referencia"] = out["din_referenciautc"].dt.date
    out["ano"] = out["din_referenciautc"].dt.year
    out["mes"] = out["din_referenciautc"].dt.month
    out["hora"] = out["din_referenciautc"].dt.hour
    return out.sort_values(["cod_areacarga", "din_referenciautc"]).reset_index(drop=True)


def to_curva_daily(df: pd.DataFrame) -> pd.DataFrame:
    """Gold da Curva de Carga: média diária por área, SÓ dias completos.

    Um dia é completo com 24 registros horários > 0 — o mesmo critério
    do `last_complete_day`, adaptado de 48 semi-horas para 24 horas.
    """
    valid = df[df["val_carga_media_mwmed"] > 0]
    daily = (
        valid.groupby(["cod_areacarga", "dat_referencia"], as_index=False)
        .agg(
            carga_media_mwmed=("val_carga_media_mwmed", "mean"),
            carga_max_mwmed=("val_carga_media_mwmed", "max"),
            carga_min_mwmed=("val_carga_media_mwmed", "min"),
            registros=("din_referenciautc", "count"),
        )
    )
    daily = daily[daily["registros"] == S3_HOURS_PER_DAY].round(2)
    return daily.sort_values(["cod_areacarga", "dat_referencia"]).reset_index(drop=True)


def _download(url: str, timeout: int = 120) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "pipeline-ons/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def backfill_curva(years: list[int] | None = None, force: bool = False,
                   bronze_dir: Path = BRONZE_DIR,
                   state_file: Path = STATE_FILE,
                   download_fn=_download) -> dict:
    """Baixa os Parquet anuais da Curva de Carga UMA VEZ (Bronze).

    Grava o arquivo original por ano + manifesto com proveniência
    S3 (URL, ETag não disponível via listagem — registra size e
    SHA-256 local) e o marcador `state/backfill_s3.json`. Sem
    `--force`, uma segunda chamada não baixa nada.
    """
    if years is None:
        years = list(range(S3_CURVA_YEARS[0], S3_CURVA_YEARS[1] + 1))
    if state_file.exists() and not force:
        marker = json.loads(state_file.read_text(encoding="utf-8"))
        print(f"[backfill] já executado em {marker.get('completed_at_utc')} "
              f"para os anos {marker.get('years')} — use --force-backfill "
              f"para refazer.", file=sys.stderr)
        return {"skipped": True, "marker": marker, "files": []}

    files = list_curva_files(years)
    missing = sorted(set(years) - {f["year"] for f in files})
    if missing:
        print(f"[backfill] atenção: anos sem arquivo no bucket: {missing}",
              file=sys.stderr)

    manifests = []
    for f in files:
        raw = download_fn(f["url"])
        dest_dir = bronze_dir / f"ano={f['year']}"
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / S3_CURVA_FILE_TEMPLATE.format(year=f["year"])
        dest.write_bytes(raw)
        manifest = {
            "dataset": S3_CURVA_DATASET_ID,
            "year": f["year"],
            "source_url": f["url"],
            "s3_key": f["key"],
            "s3_size": f["size"],
            "s3_last_modified": f["last_modified"],
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
            "file": _rel(dest),
            "bytes": len(raw),
            "sha256": _sha256_bytes(raw),
        }
        (dest_dir / f"_manifest_{f['year']}.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        print(f"[backfill] {f['year']}: {len(raw)} bytes -> "
              f"{_rel(dest)}", file=sys.stderr)
        manifests.append(manifest)

    state_file.parent.mkdir(parents=True, exist_ok=True)
    marker = {
        "source": "s3",
        "bucket": S3_BASE_URL,
        "prefix": S3_CURVA_PREFIX,
        "dataset": S3_CURVA_DATASET_ID,
        "years": [f["year"] for f in files],
        "missing_years": missing,
        "files": len(files),
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    state_file.write_text(json.dumps(marker, indent=2, ensure_ascii=False), encoding="utf-8")
    return {"skipped": False, "marker": marker, "files": manifests}


def build_curva_tables(bronze_dir: Path = BRONZE_DIR) -> dict:
    """Bronze S3 -> Silver normalizada + Gold diário (dias completos)."""
    paths = sorted(bronze_dir.rglob("CURVA_CARGA_*.parquet"))
    if not paths:
        raise SystemExit("[backfill] nenhuma Bronze S3 — rode o backfill primeiro.")
    frames = [normalize_curva(pd.read_parquet(p)) for p in paths]
    silver = pd.concat(frames, ignore_index=True).sort_values(
        ["cod_areacarga", "din_referenciautc"]).reset_index(drop=True)
    SILVER_PATH.parent.mkdir(parents=True, exist_ok=True)
    silver.to_parquet(SILVER_PATH, index=False)
    gold = to_curva_daily(silver)
    GOLD_PATH.parent.mkdir(parents=True, exist_ok=True)
    gold.to_parquet(GOLD_PATH, index=False)
    print(f"[backfill] Silver Curva: {len(silver)} linhas, "
          f"{silver['dat_referencia'].min()} a {silver['dat_referencia'].max()}")
    print(f"[backfill] Gold Curva diário: {len(gold)} linhas, "
          f"{gold['dat_referencia'].min()} a {gold['dat_referencia'].max()}")
    return {"silver_rows": len(silver), "gold_rows": len(gold),
            "silver_path": str(SILVER_PATH), "gold_path": str(GOLD_PATH)}


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Backfill S3 (uma vez) — Curva de Carga ONS")
    parser.add_argument("--years", nargs="+", type=int, default=None,
                        help="anos a baixar (padrão: 2000–2026)")
    parser.add_argument("--force-backfill", action="store_true",
                        help="refazer o backfill mesmo já tendo marcador")
    args = parser.parse_args()
    result = backfill_curva(args.years, force=args.force_backfill)
    if not result["skipped"]:
        build_curva_tables()
    print(f"[backfill] concluído: {result['marker'].get('files', 0)} arquivos")


if __name__ == "__main__":
    main()
