# QUICKSTART — Pipeline ONS, Carga de Energia Verificada

Clone e rode o teste em 5 passos (sem Java, sem Docker, sem login).

## 1. Clonar

```bash
git clone https://github.com/schusmeicer/pipeline-ons.git
cd pipeline-ons
```

## 2. Criar o ambiente

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## 3. Rodar os testes (amostra real da API da ONS)

```bash
.venv/bin/python -m pytest tests/ -v
# esperado: 6 passed
```

## 4. Rodar o pipeline na amostra (SECO, 01–07/11/2026)

```bash
.venv/bin/python -m src.run_pipeline --engine pandas --sample
# esperado: Bronze 336 registros → Silver 336 linhas → Gold 7 linhas,
# 8/8 checks de qualidade OK. Saídas em data_lake/
```

## 5. Rodar a carga completa (dados reais, 2025–2026, 4 subsistemas)

```bash
.venv/bin/python -m src.run_pipeline --engine pandas --start 2025-01-01 --end 2026-11-30
# esperado: ~134 mil registros Bronze, Gold com 2.796 linhas,
# avaliação do forecast e previsão dos próximos 7 dias em
# data_lake/gold/previsao_7d.parquet
```

## Com Docker (opcional)

```bash
docker compose up --build        # teste com a amostra
```

## Com PySpark (opcional)

Requer Java 8/11/17 instalado. Depois:

```bash
.venv/bin/pip install pyspark
spark-submit --master local[*] src/run_pipeline.py --engine spark --start 2025-01-01 --end 2026-11-30
```

Dúvidas? Ver o `README.md` (dataset, arquitetura, resultados e o que
foi / não foi testado).
