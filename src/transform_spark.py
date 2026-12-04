"""Transformações Bronze → Silver → Gold (motor PySpark).

Requer Java 8/11/17 + `pip install pyspark` (ver README — Instalação).
NÃO roda nesta VM de desenvolvimento (sem Java/Spark); a lógica é
idêntica à de `transform_pandas.py` e é validada pelos mesmos casos
de teste no motor pandas. Em Databricks, basta trocar a leitura do
Bronze para Delta Lake e o upsert por `DeltaTable.merge`.

Execução:
    spark-submit --master local[*] src/run_pipeline.py --engine spark
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import KEY_COLUMNS
from src.schema import VALUE_COLUMNS


def get_spark(app_name: str = "pipeline-ons-carga-verificada") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def to_silver(bronze: DataFrame) -> DataFrame:
    """Bronze → Silver, com as mesmas regras do motor pandas."""
    df = bronze
    df = df.withColumn("cod_areacarga", F.trim(F.col("cod_areacarga")))
    df = df.withColumn("din_atualizacao", F.to_timestamp("din_atualizacao"))
    df = df.withColumn("din_referenciautc", F.to_timestamp("din_referenciautc"))
    df = df.withColumn("dat_referencia", F.to_date("dat_referencia"))
    for col in VALUE_COLUMNS:
        df = df.withColumn(col, F.col(col).cast("double"))
    df = df.dropna(subset=["cod_areacarga", "din_referenciautc"])
    # CDC/upsert: fica a republicação mais recente de cada semi-hora.
    w = Window.partitionBy(KEY_COLUMNS).orderBy(F.col("din_atualizacao").desc())
    df = (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    df = (
        df.withColumn("ano", F.year("din_referenciautc"))
        .withColumn("mes", F.month("din_referenciautc"))
        .withColumn("hora", F.hour("din_referenciautc"))
        .withColumn("minuto", F.minute("din_referenciautc"))
        .withColumn("pct_mmgd", F.round(F.col("val_cargammgd") / F.col("val_cargaglobal"), 4))
        .withColumn(
            "pct_supervisionada",
            F.round(F.col("val_cargasupervisionada") / F.col("val_cargaglobal"), 4),
        )
        .withColumn("val_carga_liquida_mmgd", F.col("val_cargaglobalsmmgd"))
    )
    return df.orderBy(KEY_COLUMNS)


def upsert_silver(spark: SparkSession, new_silver: DataFrame, silver_path: str) -> None:
    """CDC/upsert da Silver pela chave (cod_areacarga, din_referenciautc).

    Com Delta Lake, use `DeltaTable.forPath(...).merge(...)`; em Parquet
    puro, reescreve-se a partição (ano/mês) afetada.
    """
    try:
        existing = spark.read.parquet(silver_path)
        merged = existing.join(new_silver, KEY_COLUMNS, "left_anti").unionByName(new_silver)
    except Exception:
        merged = new_silver  # primeira carga
    merged.write.mode("overwrite").partitionBy("ano", "mes").parquet(silver_path)


def to_gold_daily(silver: DataFrame) -> DataFrame:
    """Gold: carga diária por área, só dias completos (48 semi-horas)."""
    valid = silver.filter(F.col("val_cargaglobalcons") > 0)
    complete = (
        valid.groupBy("cod_areacarga", "dat_referencia")
        .agg(F.count("din_referenciautc").alias("horas"))
        .filter(F.col("horas") == 48)
        .select("cod_areacarga", "dat_referencia")
    )
    df = silver.join(complete, ["cod_areacarga", "dat_referencia"], "inner")
    return (
        df.groupBy("cod_areacarga", "dat_referencia")
        .agg(
            F.round(F.avg("val_cargaglobalcons"), 2).alias("carga_global_media_mwmed"),
            F.round(F.max("val_cargaglobalcons"), 2).alias("carga_global_max_mwmed"),
            F.round(F.min("val_cargaglobalcons"), 2).alias("carga_global_min_mwmed"),
            F.round(F.avg("val_cargammgd"), 2).alias("carga_mmgd_media_mwmed"),
            F.round(F.avg("pct_mmgd"), 4).alias("pct_mmgd_medio"),
            F.round(F.avg("pct_supervisionada"), 4).alias("pct_supervisionada_medio"),
            F.round(F.sum("val_consistencia"), 2).alias("consistencia_total_mwmed"),
            F.count("din_referenciautc").alias("registros"),
        )
        .orderBy("cod_areacarga", "dat_referencia")
    )
