"""Teste opt-in em compute Databricks com volume de testes descartável."""

import os
import shutil
from pathlib import Path
from uuid import uuid4

import pytest

from teleutils.core.orchestrators import (
    list_databricks_files,
    load_etl_configs,
    run_etl_item,
)

VOLUME = os.environ.get("TELEUTILS_TEST_DATABRICKS_VOLUME")
pytestmark = pytest.mark.skipif(
    not VOLUME, reason="TELEUTILS_TEST_DATABRICKS_VOLUME não informado"
)


@pytest.fixture(scope="module")
def databricks_volume():
    from teleutils.core.orchestrators.config import _databricks_folder

    if VOLUME is None:
        pytest.skip("TELEUTILS_TEST_DATABRICKS_VOLUME não informado")
    base = _databricks_folder(VOLUME, "TELEUTILS_TEST_DATABRICKS_VOLUME")
    root = Path(base) / f"teleutils-test-{uuid4().hex}"
    root.mkdir()
    try:
        yield root
    finally:
        shutil.rmtree(root)


@pytest.fixture(scope="module")
def databricks_spark():
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession()
    if spark is None:
        pytest.fail("É necessária uma sessão Spark Databricks ativa.")
    return spark


@pytest.mark.parametrize("kind", ["text", "parquet"])
@pytest.mark.parametrize("materialize", [True, False])
def test_volume_pipeline(databricks_volume, databricks_spark, kind, materialize):
    from teleutils.core.extractors.schemas import (
        PARQUET_DEFAULT_SCHEMAS,
        TEXT_DEFAULT_SCHEMAS,
    )

    root = databricks_volume / f"{kind}-{materialize}"
    source = root / "source"
    source.mkdir(parents=True)
    values = {
        "referencia": "synthetic-1",
        "numero_origem": "11987654321",
        "numero_destino": "21987654321",
        "duracao": "60",
        "tipo_chamada": "tandem",
        "data_hora": "261021120000",
        "data_hora_fim": "261021120100",
        "_data": "21/10/26",
        "_hora": "12:00:00",
        "data_hora_referencia": "2026-10-21 12:00:00",
    }
    if kind == "text":
        schema = "stfc_huawei_ngn_tim"
        contract = TEXT_DEFAULT_SCHEMAS[schema]
        assert contract.delimiter is not None
        fields = [""] * (max(contract.column_indices) + 1)
        for index, name in zip(contract.column_indices, contract.column_names):
            fields[index] = values.get(name, "")
        (source / "records.csv").write_text(
            contract.delimiter.join(fields) + "\n", encoding="utf-8"
        )
        pattern = "*.csv"
    else:
        schema = "stfc_italtel_ngn_tim"
        mapping = PARQUET_DEFAULT_SCHEMAS[schema].column_mapping
        fields = [name for name, _ in mapping]
        from pyspark.sql import types as T

        databricks_spark.createDataFrame(
            [tuple(values.get(target) for _, target in mapping)],
            T.StructType([T.StructField(name, T.StringType()) for name in fields]),
        ).write.parquet(str(source / "records.parquet"))
        pattern = "*.parquet"

    config = {
        "storage_type": "databricks",
        "source_folder": str(source),
        "source_file": pattern,
        "schema": schema,
        "extracted_folder": str(root / "extracted"),
        "transformed_folder": str(root / "transformed"),
        "output_file_prefix": "test",
        "operator": "synthetic",
        "service": "stfc",
        "cdr_type": "test",
    }
    result = run_etl_item(
        config, spark=databricks_spark, materialize_intermediate=materialize
    )
    assert result.status == "success", result.error_message
    assert result.paths is not None
    assert result.paths.source_file == f"{source}/{pattern}"
    assert (result.paths.extracted_file is not None) == materialize
    frame = databricks_spark.read.parquet(result.paths.transformed_file)
    assert frame.count() == 1
    assert frame.first().no_prestadora_cdr == "synthetic"
    expected = [
        path
        for path in [result.paths.extracted_file, result.paths.transformed_file]
        if path is not None
    ]
    if kind == "parquet":
        expected.append(str(source / "records.parquet"))
    assert list_databricks_files(str(root), "*.parquet", recursive=True) == sorted(
        expected
    )


def test_json_in_volume(databricks_volume):
    path = databricks_volume / "configs.json"
    path.write_text('[{"output_file_prefix": "test"}]', encoding="utf-8")
    assert load_etl_configs(str(path)) == [{"output_file_prefix": "test"}]
