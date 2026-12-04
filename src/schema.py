"""Esquema e regras de transformação compartilhadas pelos motores
pandas e PySpark. A lógica é a mesma nos dois; só muda o motor.
"""
from src.config import AREAS, KEY_COLUMNS

# Colunas numéricas da API (MWmed).
VALUE_COLUMNS = [
    "val_cargaglobal",
    "val_cargaglobalcons",
    "val_cargaglobalsmmgd",
    "val_cargasupervisionada",
    "val_carganaosupervisionada",
    "val_cargammgd",
    "val_consistencia",
]

# Colunas derivadas da camada Silver (dat_referencia já está na lista base).
DERIVED_COLUMNS = [
    "ano",
    "mes",
    "hora",                    # hora UTC (0–23)
    "minuto",                  # 0 ou 30
    "pct_mmgd",                # MMGD / carga global
    "pct_supervisionada",      # supervisionada / carga global
    "val_carga_liquida_mmgd",  # = val_cargaglobalsmmgd (alias explícito)
]

SILVER_COLUMNS = (
    ["cod_areacarga", "din_atualizacao", "dat_referencia", "din_referenciautc"]
    + VALUE_COLUMNS
    + DERIVED_COLUMNS
)

# Um dia é "completo" quando tem 48 semi-horas com carga > 0.
HALF_HOURS_PER_DAY = 48


def is_valid_area(code: str) -> bool:
    return code in AREAS
