# Configuração do dataset — ONS, Carga de Energia Verificada.
# Fonte: https://dados.ons.org.br/dataset/carga-energia-verificada
# Licença: CC-BY (Creative Commons Atribuição) — citar a ONS como fonte.
# Dicionário: https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/carga_verificada_tm/DicionarioDados_Carga_Verificada.json
#
# PARTICULARIDADES (verificadas em 2026-12-04):
# - Não há arquivos CSV/Parquet para download do dataset
#   carga_verificada_tm: ele é servido SOMENTE via API REST
#   (sem login). A ingestão chama a API em janelas de no máximo
#   3 meses por chamada.
# - O prefixo S3 dataset/carga_verificada_tm/ contém SOMENTE o
#   dicionário (JSON + PDF) — verificado em 2026-12-04 via
#   ListBucket (3 objetos) e via CKAN package_show (3 recursos:
#   dicionário PDF, API, dicionário JSON). NÃO há histórico da
#   Carga Verificada em arquivo no bucket.
# - O histórico em arquivo existe para um dataset RELACIONADO, a
#   Curva de Carga horária (dataset/curva-carga-ho/): Parquet
#   anual CURVA_CARGA_YYYY.parquet, 2000–2026, ~12,5 MB no total
#   (só os Parquet). É carga total horária por subsistema, SEM as
#   parcelas (supervisionada / não supervisionada / MMGD) e SEM
#   consistência — portanto NÃO substitui a Carga Verificada
#   semi-horária; o backfill S3 (ver src/backfill_s3.py) a trata
#   como série histórica complementar, em linhagem separada.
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

# Backfill histórico via bucket S3 público da ONS (verificado 2026-12-04).
# Fonte real: Curva de Carga horária — NÃO é a Carga Verificada.
S3_BUCKET = "ons-aws-prod-opendata"
S3_BASE_URL = "https://ons-aws-prod-opendata.s3.amazonaws.com"
S3_CURVA_PREFIX = "dataset/curva-carga-ho/"
S3_CURVA_DATASET_ID = "curva-carga-ho"
# Anos com Parquet anual verificado no bucket (listagem 2026-12-04):
# CURVA_CARGA_2000.parquet .. CURVA_CARGA_2026.parquet (27 arquivos).
S3_CURVA_YEARS = (2000, 2026)
S3_CURVA_FILE_TEMPLATE = "CURVA_CARGA_{year}.parquet"
# O S3 usa "SE" para Sudeste/Centro-Oeste; a API usa "SECO".
S3_AREA_MAP = {"SE": "SECO", "S": "S", "NE": "NE", "N": "N"}
# Curva de Carga é horária: um dia completo tem 24 registros > 0.
S3_HOURS_PER_DAY = 24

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
