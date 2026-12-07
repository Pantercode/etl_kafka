"""Criação da SparkSession e logging padronizado dos jobs."""

from __future__ import annotations

import logging
import os

from pyspark.sql import SparkSession


def configurar_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)


def criar_spark(nome_app: str) -> SparkSession:
    """Retorna a SparkSession.

    Extensões do Delta, fuso UTC e paralelismo vêm de ``spark-defaults.conf``
    (embutido na imagem), de modo que os jobs ficam livres de configuração
    de infraestrutura.
    """
    configurar_logging()
    spark = SparkSession.builder.appName(nome_app).getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
