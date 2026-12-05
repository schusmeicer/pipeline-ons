"""Orquestrador do pipeline — ONS, Carga de Energia Verificada.

Etapas: ingestão (Bronze, API ONS) → Silver (Parquet) →
Gold diário (Parquet) → qualidade → forecast (métricas + próximos 7 dias).

Motores:
  pandas — roda em qualquer máquina (é o testado nesta VM).
  spark  — mesmo pipeline em PySpark; requer Java + pyspark.

Uso:
    python -m src.run_pipeline --engine pandas --start 2025-01-01 --end 2026-11-30
    python -m src.run_pipeline --engine pandas --sample     # teste rápido
    python -m src.run_pipeline --engine spark --start 2025-01-01 --end 2026-11-30
    python -m src.run_pipeline --engine pandas --skip-ingest  # reusa a Bronze
    # Backfill histórico S3 (UMA VEZ) — Curva de Carga 2000–2026:
    python -m src.run_pipeline --source s3-backfill --backfill-once
    python -m src.run_pipeline --source s3-backfill --backfill-once --years 2025 2026
    # Depois do backfill, o incremental continua sendo via API (padrão).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR))

from src import forecast as fc  # noqa: E402
from src.backfill_s3 import build_curva_tables, backfill_curva  # noqa: E402
from src.config import AREAS, DATASET_ID  # noqa: E402
from src.ingest import ingest_area, load_watermark, save_watermark  # noqa: E402
from src.quality import run_quality_checks  # noqa: E402
from src.transform_pandas import (  # noqa: E402
    read_bronze_json,
    to_gold_daily,
    to_silver,
    write_parquet,
)


def _bronze_files(bronze_dir: Path) -> list[Path]:
    return sorted(bronze_dir.rglob("carga_verificada_*.json"))


def run_pandas(start: str, end: str, areas: list[str], skip_ingest: bool,
               sample: bool) -> dict:
    import pandas as pd
    from datetime import datetime

    bronze_dir = BASE_DIR / "data_lake" / "bronze" / DATASET_ID
    silver_path = BASE_DIR / "data_lake" / "silver" / DATASET_ID / "silver.parquet"
    gold_path = BASE_DIR / "data_lake" / "gold" / "carga_diaria.parquet"
    forecast_path = BASE_DIR / "data_lake" / "gold" / "previsao_7d.parquet"
    report_path = BASE_DIR / "data_lake" / "gold" / "_quality_report.json"
    metrics_path = BASE_DIR / "data_lake" / "gold" / "_forecast_metrics.json"

    if sample:
        # Teste rápido: 1 área, 1 semana — sem chamar a API.
        import shutil
        sample_src = BASE_DIR / "data" / "sample" / "carga_verificada_SECO_20261101_20261107.json"
        bronze_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy(sample_src, bronze_dir / sample_src.name)
        print("[run] modo --sample: usando amostra local (SECO, 01–07/11/2026)")
    elif not skip_ingest:
        s, e = datetime.strptime(start, "%Y-%m-%d").date(), datetime.strptime(end, "%Y-%m-%d").date()
        watermark = load_watermark()
        for area in areas:
            ingest_area(area, s, e)
            watermark[area] = end
        save_watermark(watermark)

    frames = [read_bronze_json(p) for p in _bronze_files(bronze_dir)]
    if not frames:
        raise SystemExit("[run] nenhuma Bronze encontrada — rode a ingestão primeiro.")
    raw = pd.concat(frames, ignore_index=True)
    print(f"[run] Bronze: {len(raw)} registros de {len(frames)} arquivos")
    silver = to_silver(raw)
    print(f"[run] Silver: {len(silver)} linhas, "
          f"{silver['dat_referencia'].min()} a {silver['dat_referencia'].max()}")
    write_parquet(silver, silver_path)

    quality = run_quality_checks(silver)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(quality, indent=2, ensure_ascii=False), encoding="utf-8")
    for name, c in quality["checks"].items():
        print(f"[quality] {'OK ' if c['passed'] else 'FALHOU'} {name}: {c['detail']}")
    for area, v in sorted(quality["last_complete_day"].items()):
        print(f"[quality] último dia completo {area}: {v['last_complete_day']} "
              f"({v['complete_days']} dias completos)")
    if not quality["all_passed"]:
        print("[quality] atenção: há checks reprovados — ver _quality_report.json")

    gold = to_gold_daily(silver)
    write_parquet(gold, gold_path)
    print(f"[run] Gold diário: {len(gold)} linhas, "
          f"{gold['dat_referencia'].min()} a {gold['dat_referencia'].max()}")

    metrics, forecast_df = None, None
    if not sample and len(gold) > 120:
        metrics = fc.evaluate(gold)
        fc.save_json(metrics, metrics_path)
        print(f"[forecast] avaliação out-of-time: {json.dumps(metrics['overall'], ensure_ascii=False)}")
        forecast_df = fc.forecast_next_days(gold)
        write_parquet(forecast_df, forecast_path)
        print(f"[forecast] próximos 7 dias: {forecast_df['dat_referencia'].min()} "
              f"a {forecast_df['dat_referencia'].max()}")
    return {"silver_rows": len(silver), "gold_rows": len(gold),
            "quality": quality, "forecast_metrics": metrics}


def run_s3_backfill(years: list[int] | None, force: bool) -> dict:
    """Backfill histórico S3 (uma vez) + tabelas da Curva de Carga."""
    result = backfill_curva(years, force=force)
    if result["skipped"]:
        print("[run] backfill S3 já feito — nada baixado. "
              "Use --force-backfill para refazer.")
        return {"backfill_skipped": True, "marker": result["marker"]}
    tables = build_curva_tables()
    return {"backfill_skipped": False, "marker": result["marker"], **tables}


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline ONS — Carga Verificada")
    parser.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    parser.add_argument("--source", choices=["api", "s3-backfill"], default="api",
                        help="api: incremental via API ONS (padrão); "
                             "s3-backfill: histórico via bucket S3 (uma vez)")
    parser.add_argument("--backfill-once", action="store_true",
                        help="com --source s3-backfill: baixar o histórico "
                             "uma vez e gravar state/backfill_s3.json")
    parser.add_argument("--years", nargs="+", type=int, default=None,
                        help="anos do backfill S3 (padrão: 2000–2026)")
    parser.add_argument("--force-backfill", action="store_true",
                        help="refazer o backfill mesmo já tendo marcador")
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end", default="2026-11-30")
    parser.add_argument("--areas", nargs="+", default=list(AREAS))
    parser.add_argument("--skip-ingest", action="store_true")
    parser.add_argument("--sample", action="store_true",
                        help="teste rápido com a amostra local (sem API)")
    args = parser.parse_args()
    if args.source == "s3-backfill":
        if not args.backfill_once:
            raise SystemExit("[run] --source s3-backfill exige --backfill-once "
                             "(o backfill é uma operação única, não incremental).")
        result = run_s3_backfill(args.years, args.force_backfill)
        print(f"[run] backfill concluído: {result}")
        return
    if args.engine == "spark":
        raise SystemExit(
            "[run] motor spark indisponível nesta VM (sem Java/PySpark). "
            "Use --engine pandas aqui, ou rode com Docker / Databricks (ver README)."
        )
    result = run_pandas(args.start, args.end, args.areas, args.skip_ingest, args.sample)
    print(f"[run] concluído: {result['silver_rows']} linhas Silver, "
          f"{result['gold_rows']} linhas Gold")


if __name__ == "__main__":
    main()
