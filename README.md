# Pipeline de Engenharia de Dados — Carga de Energia Verificada (ONS)

Pipeline end-to-end em **PySpark** (com motor **pandas** para rodar em
qualquer máquina) sobre dados públicos reais da **ONS — Carga de Energia
Verificada**, com **previsão de carga 7 dias à frente** por subsistema.

> Projeto de portfólio de **Weslley Schunemann** — Engenheiro de Dados
> (BMP), ex-Cientista de Dados (Bradesco). Stack: Python, PySpark,
> Databricks na AWS, Glue, Athena, S3, SQL, streaming e CDC.

## O dataset

| Item | Valor |
|---|---|
| Fonte | ONS — Portal de Dados Abertos |
| Dataset | **Carga de Energia Verificada** |
| Página | https://dados.ons.org.br/dataset/carga-energia-verificada |
| API | `GET https://apicarga.ons.org.br/prd/cargaverificada?dat_inicio=AAAA-MM-DD&dat_fim=AAAA-MM-DD&cod_areacarga=SECO` |
| Dicionário | https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/carga_verificada_tm/DicionarioDados_Carga_Verificada.json |
| Licença | **CC-BY** (citar a ONS como fonte) |
| Cobertura | desde 01/01/2016, semi-horária (48 registros/dia), timestamps em **UTC** |
| Áreas | `SECO` Sudeste/Centro-Oeste, `S` Sul, `NE` Nordeste, `N` Norte |
| Atualização | diária (a ONS republica os dados com consistência recorrente) |

**Particularidades verificadas em 2026-12-04 (importante):**
- Não há arquivo CSV/Parquet para baixar da Carga Verificada: o
  dataset é servido **somente via API REST** (sem login), com
  **limite de 3 meses por chamada** — a ingestão quebra a janela
  em blocos trimestrais.
- O prefixo S3 `dataset/carga_verificada_tm/` contém **somente o
  dicionário** (JSON + PDF) — verificado via ListBucket (3 objetos)
  e via CKAN (3 recursos). O histórico em arquivo existe para um
  dataset relacionado, a **Curva de Carga horária**
  (`dataset/curva-carga-ho/`): Parquet anual 2000–2026, ~12,5 MB.
  É carga total horária por subsistema, sem parcelas — por isso o
  backfill S3 (`src/backfill_s3.py`) a trata como série histórica
  complementar, em linhagem separada, e o incremental continua
  sendo via API. Ver “Backfill histórico (S3)”.
- O dia mais recente vem **parcial, com zeros** nas semi-horas ainda não
  publicadas (verificado: 04/12/2026). O pipeline o exclui do Gold e do
  forecast até completar 48 registros — ver `last_complete_day`
  em `src/quality.py` (check 9).
- A ONS republica os dados: o campo `din_atualizacao` indica a última
  republicação — é a base do upsert (CDC).

Colunas da API (MWmed, integralizadas no fim da semi-hora):
`cod_areacarga`, `din_atualizacao`, `dat_referencia`,
`din_referenciautc`, `val_cargaglobal`, `val_cargaglobalcons`,
`val_cargaglobalsmmgd`, `val_cargasupervisionada`,
`val_carganaosupervisionada`, `val_cargammgd`, `val_consistencia`.
Regra verificada nos dados: `cargaglobal = supervisionada +
não supervisionada + MMGD` (100% das linhas, ±1%).

## Arquitetura

```
API ONS (Carga Verificada)
        │  ingestão em blocos de 3 meses, sem login
        ▼
BRONZE  data_lake/bronze/carga-energia-verificada/area=<AREA>/ano=<ANO>/*.json
        │  arquivo cru + manifesto (URL, SHA-256, registros)
        ▼
SILVER  data_lake/silver/carga-energia-verificada/silver.parquet
        │  tipos, upsert por (cod_areacarga, din_referenciautc) com
        │  maior din_atualizacao, colunas derivadas, partição ano/mês
        ▼
GOLD    data_lake/gold/carga_diaria.parquet        (carga diária por área)
        data_lake/gold/previsao_7d.parquet         (previsão 7 dias)
        data_lake/gold/_quality_report.json        (9 checks, incl. último dia completo)
        data_lake/gold/_forecast_metrics.json      (métricas out-of-time)
```

**CDC / incremental:** `state/watermark.json` guarda, por área, a maior
`din_referenciautc` processada. Em reexecução, só a janela após o
watermark é buscada; republicações da ONS sobrescrevem a versão antiga
na Silver pela chave natural.

## Backfill histórico (S3) — uma vez, depois só API

```bash
# 1) UMA VEZ — histórico 2000–2026 via bucket S3 público da ONS:
python -m src.run_pipeline --source s3-backfill --backfill-once
#    ou só alguns anos:  --source s3-backfill --backfill-once --years 2025 2026
#    refazer:           --source s3-backfill --backfill-once --force-backfill
# 2) DEPOIS — o incremental continua via API, como antes:
python -m src.run_pipeline --engine pandas --start 2025-01-01 --end 2026-11-30
```

O que o backfill faz (ver `src/backfill_s3.py`): lista o bucket
`ons-aws-prod-opendata`, baixa um Parquet por ano da **Curva de
Carga horária** (`dataset/curva-carga-ho/CURVA_CARGA_YYYY.parquet`,
27 arquivos, 12,5 MB no total), grava a Bronze com manifesto
(URL S3, size, SHA-256) e gera Silver normalizada
(`data_lake/silver/curva-carga-ho/silver.parquet`, código `SE` →
`SECO`) e Gold diário (`data_lake/gold/curva_carga_diaria.parquet`,
só dias completos de 24 h). Grava `state/backfill_s3.json` — uma
segunda execução sem `--force-backfill` não baixa nada.

Atenção: a Curva de Carga **não é** a Carga Verificada — é carga
total horária, sem as parcelas supervisionada/não supervisionada/
MMGD e sem consistência. Por isso ela fica numa linhagem separada
e não entra na Silver da API.

## Último dia completo

`last_complete_day()` (`src/quality.py`): para cada área, o último
dia com **48 semi-horas e `val_cargaglobalcons` > 0 em todas** —
sem os zeros do dia corrente ainda não publicado. O Gold
(`complete_days`, em `src/transform_pandas.py`) só vai até esse
dia, e o relatório de qualidade registra o valor por área
(check 9, `ultimo_dia_completo_por_area`: reprova se alguma área
não tem dia completo ou se o último completo está a mais de 7
dias do dia mais recente). Na amostra: último dia completo SECO =
2026-11-07 (7 dias completos).

## A previsão

- **Alvo:** média diária da carga global consistida
  (`val_cargaglobalcons`, MWmed), por subsistema, **7 dias à frente**.
- **Avaliação out-of-time (sem vazamento):** treino 2025-01-01 a
  2026-10-31, teste 2026-11-01 a 2026-11-30 (30 dias × 4 áreas).
- **Baseline:** seasonal naive — mesmo dia da semana anterior (lag 7).
- **Modelo:** XGBoost por área, com lags 1/7/14/28 dias, médias móveis
  7/28 dias, dia da semana, mês e tendência. Sem XGBoost, o código usa
  `HistGradientBoosting` (scikit-learn) com as mesmas features.

### Resultados reais — execução de 2026-12-04

| Área | Baseline lag 7 (WMAPE) | XGBoost (WMAPE) | XGBoost MAE |
|---|---|---|---|
| N | 2,94% | **2,32%** | 226,58 MWmed |
| NE | 5,01% | **3,80%** | 610,31 MWmed |
| S | 6,11% | **4,37%** | 644,59 MWmed |
| SECO | 6,75% | **3,47%** | 1.676,64 MWmed |
| **Geral** | **5,91%** | **3,55%** | **789,53 MWmed** |

O XGBoost venceu o baseline nas 4 áreas. Volume da execução:
Bronze **134.208 registros** (32 arquivos), Silver **134.208 linhas**
(2025-01-01 a 2026-11-30), Gold **2.796 linhas** (699 dias × 4 áreas),
**8/8 checks de qualidade aprovados** (execução de 2026-12-04; hoje são 9 checks, com o novo check de último dia completo). SECO em 2026: carga média
46.306,3 MWmed, máxima 64.248,4 MWmed, MMGD médio 9,46% da carga.

Próximos 7 dias previstos (modelo re-treinado com todos os dias
completos, até 30/11/2026) — SECO, carga média diária prevista:

| Data | Previsto (MWmed) | Baseline lag 7 |
|---|---|---|
| 2026-12-01 | 49.005,03 | 54.210,92 |
| 2026-12-02 | 47.997,41 | 54.037,70 |
| 2026-12-03 | 48.822,34 | 51.674,19 |
| 2026-12-04 | 49.687,93 | 48.673,47 |
| 2026-12-05 | 46.918,98 | 45.649,59 |
| 2026-12-06 | 44.631,10 | 42.666,91 |
| 2026-12-07 | 49.609,46 | 49.323,72 |

A tabela completa (4 áreas × 7 dias) está em
`data_lake/gold/previsao_7d.parquet`.

## Como rodar

### Teste rápido (2 minutos, sem API, sem Java, sem Docker)

```bash
git clone https://github.com/schusmeicer/pipeline-ons.git
cd pipeline-ons
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest tests/ -v          # 15 testes, amostra real SECO
.venv/bin/python -m src.run_pipeline --engine pandas --sample
```

### Carga completa (motor pandas)

```bash
.venv/bin/python -m src.run_pipeline --engine pandas --start 2025-01-01 --end 2026-11-30
# ou: make run
```

### Backfill histórico S3 (uma vez) + incremental via API

```bash
# 1) UMA VEZ — Curva de Carga 2000–2026 via bucket S3 da ONS (~12,5 MB):
.venv/bin/python -m src.run_pipeline --source s3-backfill --backfill-once
#    só alguns anos: --years 2025 2026 | refazer: --force-backfill
# 2) DEPOIS — incremental via API, como antes:
.venv/bin/python -m src.run_pipeline --engine pandas --start 2025-01-01 --end 2026-11-30
# A Carga Verificada NÃO tem histórico em arquivo no S3 (só o dicionário);
# o backfill usa a Curva de Carga horária, em linhagem separada (ver README).
```

### Motor PySpark (requer Java 8/11/17)

```bash
# Ubuntu/Debian: sudo apt install openjdk-17-jre-headless
pip install pyspark
spark-submit --master local[*] src/run_pipeline.py --engine spark --start 2025-01-01 --end 2026-11-30
# Em Databricks: suba src/ como notebook/job e aponte a Bronze para Delta Lake.
```

### Com Docker (requer Docker instalado)

```bash
docker compose up --build        # teste com a amostra
docker compose run pipeline python3 -m src.run_pipeline --engine spark --start 2025-01-01 --end 2026-11-30
```

## O que foi testado — e o que não foi

| Item | Status |
|---|---|
| API da ONS (download real, sem login) | ✅ verificado 2026-12-04 |
| Bucket S3: `carga_verificada_tm/` só tem o dicionário (ListBucket + CKAN) | ✅ verificado 2026-12-04 |
| Backfill S3: Curva de Carga 2025, Parquet real (383.346 bytes, 35.040 linhas, Gold 1.460) | ✅ executado 2026-12-05 |
| Último dia completo por área (check 9) | ✅ 9/9 checks na amostra |
| Ingestão 2025–2026, 4 áreas, 32 chamadas | ✅ 134.208 registros |
| Transformações pandas + qualidade + forecast | ✅ executado, métricas acima |
| Testes unitários (`pytest tests/`) | ✅ 15 passed (6 originais + 9 novos) |
| Código PySpark (`transform_spark.py`) | ⚠️ só revisado + `py_compile` — **não executado** (esta VM não tem Java/Spark) |
| Dockerfile / docker-compose | ⚠️ não testados aqui (Docker não instalado nesta VM) — validar com `docker compose up` na sua máquina |

## Estrutura

```
pipeline-ons/
├── README.md                  # este arquivo
├── QUICKSTART.md              # clone e rode em 5 passos
├── requirements.txt           # pyspark, pandas, pyarrow, requests, sklearn, xgboost, pytest
├── Dockerfile                 # Java 17 + Python 3.12 (Spark pronto)
├── docker-compose.yml         # serviço pipeline com volumes
├── Makefile                   # install / test / sample / run / run-spark / docker-test
├── .gitignore
├── src/
│   ├── config.py              # dataset, API, áreas, licença
│   ├── schema.py              # esquema e regras compartilhadas
│   ├── ingest.py              # Bronze via API ONS (blocos de 3 meses) + watermark
│   ├── transform_pandas.py    # Silver + Gold (motor pandas)
│   ├── transform_spark.py     # Silver + Gold + upsert (motor PySpark)
│   ├── quality.py             # 9 checks de qualidade + last_complete_day
│   ├── backfill_s3.py         # backfill S3 (Curva de Carga, uma vez)
│   ├── forecast.py            # baseline + XGBoost, avaliação out-of-time
│   └── run_pipeline.py        # orquestrador (pandas/spark, sample, skip-ingest)
├── tests/
│   ├── test_pipeline.py       # 6 testes com amostra real da API
│   └── test_s3_backfill.py    # 9 testes: S3, último dia completo, backfill
└── data/
    └── sample/
        └── carga_verificada_SECO_20261101_20261107.json   # 336 registros reais
```

`data_lake/` (Bronze/Silver/Gold gerados) e `state/` (watermark) são
gerados na execução e **não vão para o Git** (ver `.gitignore`).

## Publicar no GitHub (passo manual — ler antes do push)

O app do Muse **não consegue criar repositórios** (a API do GitHub
retorna 403 para o App). Por isso o repositório precisa ser criado
por você, uma vez:

1. No GitHub, crie o repositório **`pipeline-ons`**, **público**,
   **vazio** (sem README, sem .gitignore, sem licença).
2. Libere o acesso: GitHub → foto do perfil → **Settings** →
   **Applications** → **Meta Muse AI** → **Configure** →
   **Repository access** → adicione `pipeline-ons` → **Save**.
3. Avise o Muse (“pode subir o pipeline-ons”) — aí é feito o push
   dos arquivos deste projeto para a branch `main`.

Depois disso, o portfólio em https://schusmeicer.github.io/ pode
ganhar o link para este projeto.

## Licença dos dados

Dados da ONS sob **CC-BY** — ao reutilizar, cite o Operador Nacional
do Sistema Elétrico (ONS) como fonte. Código deste repositório: uso
livre para fins de portfólio.
