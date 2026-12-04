"""Previsão da carga verificada (Gold → forecast).

O QUE É PREVISTO
    Média diária da carga global consistida (`val_cargaglobalcons`,
    MWmed), por subsistema (SECO, S, NE, N), 7 dias à frente.

COMO É AVALIADO (out-of-time, sem vazamento)
    Treino: 2025-01-01 a 2026-10-31. Teste: 2026-11-01 a 2026-11-30
    (30 dias nunca vistos no treino). Métricas: MAE, MAPE e WMAPE.

MODELOS
    baseline — seasonal naive: previsão = valor do mesmo dia da
    semana anterior (lag 7). É o piso que qualquer modelo deve bater.
    xgboost — XGBoost regressor por área, com lags 1/7/14/28 dias,
    médias móveis 7/28 dias, dia da semana, mês e tendência.
    Se o xgboost não estiver instalado, usa HistGradientBoosting
    (scikit-learn) com as mesmas features.

Depois da avaliação, o modelo é re-treinado com todos os dias
completos e gera a previsão dos próximos 7 dias após o último dia
completo, com o intervalo do baseline como referência.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

TARGET = "carga_global_media_mwmed"
HORIZON_DAYS = 7
TEST_START = "2026-11-01"


def make_features(daily: pd.DataFrame) -> pd.DataFrame:
    """Features de lag a partir da série diária por área."""
    df = daily.sort_values(["cod_areacarga", "dat_referencia"]).copy()
    df["dat_referencia"] = pd.to_datetime(df["dat_referencia"])
    df["dow"] = df["dat_referencia"].dt.day_of_week
    df["mes"] = df["dat_referencia"].dt.month
    df["tendencia"] = df.groupby("cod_areacarga").cumcount()
    for lag in (1, 7, 14, 28):
        df[f"lag_{lag}"] = df.groupby("cod_areacarga")[TARGET].shift(lag)
    df["media_movel_7d"] = (
        df.groupby("cod_areacarga")[TARGET]
        .transform(lambda s: s.shift(1).rolling(7).mean())
    )
    df["media_movel_28d"] = (
        df.groupby("cod_areacarga")[TARGET]
        .transform(lambda s: s.shift(1).rolling(28).mean())
    )
    return df


FEATURES = [
    "lag_1", "lag_7", "lag_14", "lag_28",
    "media_movel_7d", "media_movel_28d", "dow", "mes", "tendencia",
]


def _get_model():
    try:
        from xgboost import XGBRegressor

        return XGBRegressor(
            n_estimators=300, max_depth=4, learning_rate=0.05,
            subsample=0.9, colsample_bytree=0.9, random_state=42,
            n_jobs=2,
        ), "xgboost"
    except ImportError:
        from sklearn.ensemble import HistGradientBoostingRegressor

        return HistGradientBoostingRegressor(random_state=42), "hist_gb"


def _metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict:
    y_true, y_pred = np.asarray(y_true, float), np.asarray(y_pred, float)
    mae = float(np.mean(np.abs(y_true - y_pred)))
    mape = float(np.mean(np.abs(y_true - y_pred) / np.maximum(np.abs(y_true), 1e-9)))
    wmape = float(np.sum(np.abs(y_true - y_pred)) / np.sum(np.abs(y_true)))
    return {"mae_mwmed": round(mae, 2), "mape": round(mape, 4), "wmape": round(wmape, 4)}


def evaluate(daily: pd.DataFrame, test_start: str = TEST_START) -> dict:
    """Treina até `test_start` e avalia no período de teste, por área."""
    feats = make_features(daily)
    test_start_ts = pd.Timestamp(test_start)
    train = feats[feats["dat_referencia"] < test_start_ts].dropna(subset=FEATURES)
    test = feats[feats["dat_referencia"] >= test_start_ts].dropna(subset=FEATURES)
    results: dict = {"test_start": test_start, "areas": {}, "overall": {}}
    model_name = None
    all_true, all_base, all_pred = [], [], []
    for area, g_test in test.groupby("cod_areacarga"):
        g_train = train[train["cod_areacarga"] == area]
        if len(g_train) < 60 or len(g_test) == 0:
            continue
        model, model_name = _get_model()
        model.fit(g_train[FEATURES], g_train[TARGET])
        pred = model.predict(g_test[FEATURES])
        base = g_test["lag_7"].to_numpy()
        true = g_test[TARGET].to_numpy()
        results["areas"][area] = {
            "n_test_days": int(len(g_test)),
            "baseline_lag7": _metrics(true, base),
            "modelo": _metrics(true, pred),
        }
        all_true += list(true)
        all_base += list(base)
        all_pred += list(pred)
    results["model"] = model_name
    results["overall"] = {
        "baseline_lag7": _metrics(np.array(all_true), np.array(all_base)),
        "modelo": _metrics(np.array(all_true), np.array(all_pred)),
    }
    return results


def forecast_next_days(daily: pd.DataFrame, horizon: int = HORIZON_DAYS) -> pd.DataFrame:
    """Re-treina com todos os dias completos e prevê os próximos `horizon` dias."""
    feats = make_features(daily).dropna(subset=FEATURES)
    rows = []
    last_date = pd.to_datetime(daily["dat_referencia"]).max()
    for area, g in feats.groupby("cod_areacarga"):
        model, _ = _get_model()
        model.fit(g[FEATURES], g[TARGET])
        hist = g.set_index("dat_referencia")[TARGET].copy()
        cur = last_date
        for _ in range(horizon):
            cur = cur + pd.Timedelta(days=1)
            dow, mes = cur.day_of_week, cur.month
            trend = len(hist) + 1
            lag = lambda d: hist.get(cur - pd.Timedelta(days=d), np.nan)  # noqa: E731
            feats_row = pd.DataFrame([{
                "lag_1": lag(1), "lag_7": lag(7), "lag_14": lag(14), "lag_28": lag(28),
                "media_movel_7d": hist.tail(7).mean(),
                "media_movel_28d": hist.tail(28).mean(),
                "dow": dow, "mes": mes, "tendencia": trend,
            }])
            pred = float(model.predict(feats_row[FEATURES])[0])
            base = float(hist.get(cur - pd.Timedelta(days=7), np.nan))
            rows.append({
                "cod_areacarga": area,
                "dat_referencia": cur.date().isoformat(),
                "carga_prevista_mwmed": round(pred, 2),
                "baseline_lag7_mwmed": round(base, 2) if pd.notna(base) else None,
            })
            hist.loc[cur] = pred  # previsão recursiva: alimenta os próximos lags
    out = pd.DataFrame(rows).sort_values(["dat_referencia", "cod_areacarga"])
    return out.reset_index(drop=True)


def save_json(obj: dict, path: str | Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf-8")
