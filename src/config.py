# Configuração do dataset — ONS, Carga de Energia Verificada.
# Fonte: https://dados.ons.org.br/dataset/carga-energia-verificada
# Licença: CC-BY (Creative Commons Atribuição) — citar a ONS como fonte.
# Dicionário: https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/carga_verificada_tm/DicionarioDados_Carga_Verificada.json
#
# PARTICULARIDADES (verificadas em 2026-12-04):
# - Não há arquivos CSV/Parquet para download: o dataset é servido
#   SOMENTE via API REST (sem login). A ingestão chama a API em janelas
#   de no máximo 3 meses por chamada.
# - Periodicidade semi-horária (48 registros/dia), timestamps em UTC
#   (din_referenciautc = fim do intervalo). Brasília = UTC-3.
# - Dados desde 01/01/2016. O dia mais recente vem parcial, com zeros
#   nas semi-horas ainda não publicadas — o pipeline o exclui do
#   Gold/forecast (ver quality.py) até completar 48 registros.
# - A ONS republica os dados com consistência recorrente: o campo
#   din_atualizacao indica a última republicação — é a base do upsert.

DATASET_ID = "carga-energia-verificada"
DATASET_NAME = "Carga de Energia Verificada"
SOURCE_PORTAL = "https://dados.ons.org.br/dataset/carga-energia-verificada"
API_BASE_URL = "https://apicarga.ons.org.br/prd"
API_ENDPOINT = "/cargaverificada"
API_MAX_MONTHS_PER_CALL = 3
LICENSE = "CC-BY — Operador Nacional do Sistema Elétrico (ONS)"

# Áreas de carga dos 4 subsistemas (o forecasting é feito por área).
AREAS = {
    "SECO": "Subsistema Sudeste/Centro-Oeste",
    "S": "Subsistema Sul",
    "NE": "Subsistema Nordeste",
    "N": "Subsistema Norte",
}

# Janela padrão da carga completa (o dia corrente fica fora do Gold).
DEFAULT_START = "2025-01-01"
DEFAULT_END = "2026-11-30"

# Colunas da resposta da API (valores em MWmed, integralizados no
# fim do intervalo da semi-hora).
API_COLUMNS = [
    "cod_areacarga",
    "din_atualizacao",
    "dat_referencia",
    "din_referenciautc",
    "val_cargaglobal",
    "val_cargaglobalcons",
    "val_cargaglobalsmmgd",
    "val_cargasupervisionada",
    "val_carganaosupervisionada",
    "val_cargammgd",
    "val_consistencia",
]

# Chave natural (usada no upsert/CDC). Uma mesma semi-hora pode ser
# republicada com novo din_atualizacao — fica a versão mais recente.
KEY_COLUMNS = ["cod_areacarga", "din_referenciautc"]

# Alvo da previsão: carga global consistida (é a série que a própria
# ONS usa nos modelos de previsão de carga).
TARGET_COLUMN = "val_cargaglobalcons"
