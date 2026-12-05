"""Testes de qualidade de dados da camada Silver.

Regras:
  1. volume mínimo: Silver não vazia
  2. completude: sem nulos nas chaves e nos valores de carga
  3. unicidade: sem duplicatas em (cod_areacarga, din_referenciautc)
  4. domínio: áreas só em {SECO, S, NE, N}; carga consistida >= 0
  5. consistência: carga global = supervisionada + não supervisionada
     + MMGD (dentro de 1% — verificado nos dados reais da API)
  6. dia parcial: o dia mais recente pode estar incompleto (zeros);
     ele é sinalizado, não reprova o pipeline — Gold/forecast o excluem
  7. último dia completo: para cada área, o último dia com 48
     semi-horas e carga consistida > 0 em todas (ver
     `last_complete_day`); o Gold só vai até ele — verificado no
     relatório como check 9
"""
from __future__ import annotations

import pandas as pd

from src.config import AREAS, KEY_COLUMNS
from src.schema import HALF_HOURS_PER_DAY, VALUE_COLUMNS


def last_complete_day(silver: pd.DataFrame,
                      target_col: str = "val_cargaglobalcons",
                      expected: int = HALF_HOURS_PER_DAY) -> dict:
    """Último dia COMPLETO por área.

    Um dia é completo quando tem `expected` registros (48 semi-horas
    na Carga Verificada) com carga > 0 — ou seja, sem os zeros das
    semi-horas ainda não publicadas pela ONS no dia corrente.
    Retorna, por área:
      last_complete_day (ISO ou None), complete_days (nº de dias
      completos), incomplete_trailing_days (dias após o último
      completo, com nº de registros > 0 — normalmente só o dia
      corrente, parcial).
    """
    out: dict[str, dict] = {}
    if silver.empty:
        return out
    df = silver.copy()
    df["_ok"] = df[target_col] > 0
    total = (
        df.groupby(["cod_areacarga", "dat_referencia"], as_index=False)
        .agg(total=("din_referenciautc", "count"))
    )
    valid = (
        df[df["_ok"]]
        .groupby(["cod_areacarga", "dat_referencia"], as_index=False)
        .agg(valid=("din_referenciautc", "count"))
    )
    counts = total.merge(valid, how="left", on=["cod_areacarga", "dat_referencia"])
    counts["valid"] = counts["valid"].fillna(0).astype(int)
    for area, sub in counts.groupby("cod_areacarga"):
        complete = sub[sub["valid"] == expected]["dat_referencia"]
        last = max(complete) if len(complete) else None
        if last is not None:
            trailing = sub[sub["dat_referencia"] > last]
        else:
            trailing = sub
        out[str(area)] = {
            "last_complete_day": str(last) if last is not None else None,
            "complete_days": int(len(complete)),
            "incomplete_trailing_days": [
                {"date": str(d), "valid_hours": int(v), "total_rows": int(t)}
                for d, v, t in zip(trailing["dat_referencia"],
                                   trailing["valid"], trailing["total"])
            ],
        }
    return out


def run_quality_checks(silver: pd.DataFrame) -> dict:
    checks: dict[str, dict] = {}

    def _add(name: str, passed: bool, detail: str):
        checks[name] = {"passed": bool(passed), "detail": detail}

    _add("volume_minimo", len(silver) > 0, f"{len(silver)} linhas na Silver")

    key_nulls = int(silver[KEY_COLUMNS].isna().sum().sum())
    _add("sem_nulos_na_chave", key_nulls == 0, f"{key_nulls} nulos nas chaves")

    value_nulls = int(silver[VALUE_COLUMNS].isna().sum().sum())
    _add("sem_nulos_nos_valores", value_nulls == 0, f"{value_nulls} nulos nos valores")

    dups = int(silver.duplicated(subset=KEY_COLUMNS).sum())
    _add("sem_duplicatas_na_chave", dups == 0, f"{dups} duplicatas")

    invalid = sorted(set(silver["cod_areacarga"]) - set(AREAS))
    _add("areas_validas", not invalid, f"inválidas: {invalid or 'nenhuma'}")

    neg = int((silver["val_cargaglobalcons"] < 0).sum())
    _add("carga_consistida_nao_negativa", neg == 0, f"{neg} valores negativos")

    parts = (
        silver["val_cargasupervisionada"]
        + silver["val_carganaosupervisionada"]
        + silver["val_cargammgd"]
    )
    diff = (silver["val_cargaglobal"] - parts).abs()
    tol = silver["val_cargaglobal"].abs() * 0.01
    ok_ratio = float((diff <= tol).mean()) if len(silver) else 0.0
    _add(
        "parcelas_somam_carga_global",
        ok_ratio >= 0.99,
        f"{ok_ratio:.2%} das linhas com supervisionada + não supervisionada "
        f"+ MMGD = carga global (±1%)",
    )

    last_date = silver["dat_referencia"].max()
    last_rows = silver[silver["dat_referencia"] == last_date]
    last_ok = int((last_rows["val_cargaglobalcons"] > 0).sum())
    _add(
        "dia_mais_recente_parcial",
        True,  # informativo: nunca reprova
        f"último dia {last_date}: {last_ok}/{len(last_rows)} semi-horas "
        f"com carga > 0 (zeros = ainda não publicado pela ONS)",
    )

    # Check 9 — último dia completo por área (48 semi-horas > 0).
    # Reprova se alguma área não tem nenhum dia completo, ou se o
    # último dia completo está a mais de 7 dias do dia mais recente
    # (dado defasado). O Gold só vai até esse dia (ver complete_days).
    lcd = last_complete_day(silver)
    lcd_detail = ", ".join(
        f"{a}: {v['last_complete_day'] or 'nenhum'} ({v['complete_days']} dias completos)"
        for a, v in sorted(lcd.items())
    )
    lcd_passed = bool(lcd) and all(
        v["last_complete_day"] is not None
        and (last_date - pd.to_datetime(v["last_complete_day"]).date()).days <= 7
        for v in lcd.values()
    )
    _add("ultimo_dia_completo_por_area", lcd_passed, lcd_detail or "sem áreas")

    passed = sum(1 for c in checks.values() if c["passed"])
    return {
        "total_checks": len(checks),
        "passed": passed,
        "failed": len(checks) - passed,
        "all_passed": passed == len(checks),
        "last_complete_day": lcd,
        "checks": checks,
    }
