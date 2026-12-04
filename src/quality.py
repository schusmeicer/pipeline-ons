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
"""
from __future__ import annotations

import pandas as pd

from src.config import AREAS, KEY_COLUMNS
from src.schema import HALF_HOURS_PER_DAY, VALUE_COLUMNS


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

    passed = sum(1 for c in checks.values() if c["passed"])
    return {
        "total_checks": len(checks),
        "passed": passed,
        "failed": len(checks) - passed,
        "all_passed": passed == len(checks),
        "checks": checks,
    }
