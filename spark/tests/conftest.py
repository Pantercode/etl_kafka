"""Fixtures PySpark para testes locais (Spark local[2] + Delta Lake).

Execução (dentro da imagem Spark, que já possui os JARs do Delta):

    docker compose run --rm --no-deps spark-master \
        python3 -m pytest /opt/spark-tests -v
"""

import sys

import pytest

sys.path.insert(0, "/opt/spark-apps")

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    sessao = (
        SparkSession.builder.master("local[2]")
        .appName("testes")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    sessao.sparkContext.setLogLevel("ERROR")
    yield sessao
    sessao.stop()
