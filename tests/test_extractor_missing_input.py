import logging
import sys
from unittest.mock import Mock

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from teleutils.core.extractors import (
    CDRParquetExtractor,
    CDRTextExtractor,
)
from teleutils.core.extractors.schemas import CDRTextSchema
from teleutils.core.orchestrators import run_etl_item


@pytest.fixture(scope="module")
def spark():
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("SPARK_LOCAL_IP", "127.0.0.1")
        environment.setenv("PYSPARK_PYTHON", sys.executable)
        session = (
            SparkSession.builder.master("local[2]")
            .appName("teleutils-missing-input-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        try:
            yield session
        finally:
            session.stop()


@pytest.mark.parametrize(
    ("kind", "source_kind"),
    [
        (kind, source_kind)
        for kind in ("csv", "rdd", "parquet")
        for source_kind in ("missing", "glob", "folder")
    ]
    + [("parquet", "list")],
)
@pytest.mark.parametrize("method", ["extract", "extract_dataframe"])
def test_missing_input_warns_once_and_preserves_output(
    spark, tmp_path, caplog, kind, source_kind, method
):
    if kind == "parquet":
        extractor = CDRParquetExtractor(spark)
        schema = "stfc_italtel_ngn_tim"
        existing = tmp_path / "existing.parquet"
        spark.createDataFrame([("value",)], "value string").write.parquet(str(existing))
    else:
        extractor = CDRTextExtractor(spark)
        schema = "stfc_7n_oi" if kind == "rdd" else "stfc_huawei_ngn_tim"
        existing = tmp_path / "existing.txt"
        existing.write_text("value\n", encoding="utf-8")

    missing = tmp_path / ("missing-*.txt" if source_kind == "glob" else "missing.txt")
    if source_kind == "folder":
        missing = tmp_path / "missing-folder" / existing.name
    if source_kind == "list":
        sources = ([str(existing), str(missing)],)
    elif kind == "parquet":
        sources = (str(missing),)
    else:
        sources = (str(missing.parent), missing.name)
    target = tmp_path / "output"
    target.mkdir()
    marker = target / "untouched.txt"
    marker.write_text("preserve", encoding="utf-8")
    arguments = {"operator": "op", "service": "voz", "cdr_type": "cdr"}

    with caplog.at_level(logging.INFO):
        if method == "extract":
            result = extractor.extract(*sources, str(target), schema, **arguments)
        else:
            result = extractor.extract_dataframe(*sources, schema, **arguments)

    assert result is None
    assert marker.read_text(encoding="utf-8") == "preserve"
    records = [
        record
        for record in caplog.records
        if record.name == extractor.__class__.__module__
    ]
    warnings = [record for record in records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "missing" in warnings[0].getMessage()
    assert not any(record.exc_info for record in records)
    assert not any(
        "concluída com sucesso" in record.getMessage()
        or "preparado, sem persistência" in record.getMessage()
        for record in records
    )


@pytest.mark.parametrize("kind", ["csv", "parquet"])
def test_spark_missing_path_is_a_warning_without_exception(kind, caplog):
    error = AnalysisException(message="missing input")
    error.error_class = "PATH_NOT_FOUND"
    spark = Mock()
    if kind == "csv":
        extractor = CDRTextExtractor(spark)
        schema = "stfc_huawei_ngn_tim"
        spark.read.option.return_value.csv.side_effect = error
    else:
        extractor = CDRParquetExtractor(spark)
        schema = "stfc_italtel_ngn_tim"
        spark.read.option.return_value.option.return_value.parquet.side_effect = error

    sources = ("missing-input",) if kind == "parquet" else (".", "missing-input")
    with caplog.at_level(logging.INFO):
        assert extractor.extract_dataframe(*sources, schema) is None

    warnings = [
        record
        for record in caplog.records
        if record.name == extractor.__class__.__module__
        and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "missing-input" in warnings[0].getMessage()
    assert warnings[0].exc_info is None
    assert "preparado, sem persistência" not in caplog.text


@pytest.mark.parametrize("kind", ["csv", "parquet"])
def test_other_analysis_exception_is_propagated(kind, caplog):
    error = AnalysisException(message="outra falha")
    spark = Mock()
    if kind == "csv":
        extractor = CDRTextExtractor(spark)
        schema = "stfc_huawei_ngn_tim"
        spark.read.option.return_value.csv.side_effect = error
    else:
        extractor = CDRParquetExtractor(spark)
        schema = "stfc_italtel_ngn_tim"
        spark.read.option.return_value.option.return_value.parquet.side_effect = error

    sources = ("input",) if kind == "parquet" else (".", "input")
    with caplog.at_level(logging.INFO), pytest.raises(AnalysisException) as captured:
        extractor.extract_dataframe(*sources, schema)

    assert captured.value is error
    assert any(
        record.levelno == logging.ERROR
        and f"{type(error).__name__}:" in record.getMessage()
        and record.exc_info is None
        for record in caplog.records
    )


@pytest.mark.parametrize("kind", ["csv", "parquet"])
@pytest.mark.parametrize("show_traceback", [False, True])
def test_extractor_traceback_option(kind, show_traceback, caplog):
    error = RuntimeError("primeira linha\nsegunda linha")
    spark = Mock()
    if kind == "csv":
        extractor = CDRTextExtractor(spark, show_traceback=show_traceback)
        spark.read.option.return_value.csv.side_effect = error
        args = (".", "input", "stfc_huawei_ngn_tim")
    else:
        extractor = CDRParquetExtractor(spark, show_traceback=show_traceback)
        spark.read.option.return_value.option.return_value.parquet.side_effect = error
        args = ("input", "stfc_italtel_ngn_tim")

    with pytest.raises(RuntimeError) as captured:
        extractor.extract_dataframe(*args)
    assert captured.value is error
    failure = next(
        record for record in caplog.records if record.levelno == logging.ERROR
    )
    assert ("segunda linha" in failure.getMessage()) is show_traceback
    assert bool(failure.exc_info) is show_traceback


def test_other_text_file_error_is_propagated(caplog):
    error = FileNotFoundError("outra falha do filesystem")
    spark = Mock()
    spark.read.option.return_value.text.side_effect = error
    extractor = CDRTextExtractor(spark)
    with caplog.at_level(logging.INFO), pytest.raises(FileNotFoundError) as captured:
        extractor.extract_dataframe(".", "input", "stfc_7n_oi")

    assert captured.value is error
    assert any(
        record.levelno == logging.ERROR
        and "FileNotFoundError: outra falha do filesystem" in record.getMessage()
        and record.exc_info is None
        for record in caplog.records
    )


def test_csv_schema_inference_failure_with_matching_files_is_propagated(caplog):
    error = AnalysisException(message="não foi possível inferir o schema")
    error.error_class = "UNABLE_TO_INFER_SCHEMA"
    spark = Mock()
    reader = spark.read.option.return_value
    reader.csv.side_effect = error
    reader.text.return_value.inputFiles.return_value = ["file:///input.csv"]

    extractor = CDRTextExtractor(spark)
    with pytest.raises(AnalysisException) as captured:
        extractor.extract_dataframe(".", "*.csv", "stfc_huawei_ngn_tim")

    assert captured.value is error
    assert not any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.parametrize(
    ("folder", "filename", "error", "argument"),
    [
        (None, "*.gz", TypeError, "source_folder"),
        (" ", "*.gz", ValueError, "source_folder"),
        (".", [], TypeError, "source_file"),
        (".", "", ValueError, "source_file"),
        (".", "sub/file.gz", ValueError, "source_file"),
    ],
)
def test_invalid_text_source_is_logged_before_reading(
    caplog, folder, filename, error, argument
):
    spark = Mock()
    with pytest.raises(error, match=argument) as captured:
        CDRTextExtractor(spark).extract_dataframe(
            source_folder=folder, source_file=filename, cdr_schema="stfc_7n_oi"
        )
    assert spark.mock_calls == []
    assert any(
        record.levelno == logging.ERROR
        and f"{type(captured.value).__name__}:" in record.getMessage()
        and record.exc_info is None
        for record in caplog.records
    )


@pytest.mark.parametrize("read_as_text", [True, False])
def test_empty_matching_file_is_not_missing(spark, tmp_path, read_as_text):
    (tmp_path / "empty.txt").touch()
    schema = CDRTextSchema(
        "custom",
        ",",
        "value string",
        False,
        None,
        (0,),
        (),
        ("payload",),
        "test",
        read_as_text=read_as_text,
    )
    result = CDRTextExtractor(spark, {"custom": schema}).extract_dataframe(
        str(tmp_path), "*.txt", "custom"
    )
    assert result is not None
    assert result.collect() == []


@pytest.mark.parametrize("kind", ["csv", "parquet"])
@pytest.mark.parametrize("materialize_intermediate", [True, False])
def test_missing_input_is_reported_by_real_etl(
    spark, tmp_path, caplog, kind, materialize_intermediate
):
    schema = "stfc_huawei_ngn_tim" if kind == "csv" else "stfc_italtel_ngn_tim"
    config = {
        "storage_type": "local",
        "source_folder": str(tmp_path / "input"),
        "source_file": "missing-*",
        "schema": schema,
        "extracted_folder": str(tmp_path / "extracted"),
        "transformed_folder": str(tmp_path / "transformed"),
        "output_file_prefix": "test",
        "operator": "op",
        "service": "voz",
        "cdr_type": "cdr",
    }
    intermediate = tmp_path / "extracted" / "test_extracted.parquet"
    output = tmp_path / "transformed" / "test_transformed.parquet"
    for path in (intermediate, output):
        path.mkdir(parents=True)
        (path / "untouched.txt").write_text("preserve", encoding="utf-8")

    with caplog.at_level(logging.INFO):
        result = run_etl_item(
            config, spark=spark, materialize_intermediate=materialize_intermediate
        )

    assert (result.status, result.stage, result.completed_stages) == (
        "execution_error",
        "extraction",
        (),
    )
    assert result.error_type == "InputNotFound"
    assert result.paths.source_file in result.error_message
    for path in (intermediate, output):
        assert (path / "untouched.txt").read_text(encoding="utf-8") == "preserve"
    assert not any(record.exc_info for record in caplog.records)
    warnings = [
        record
        for record in caplog.records
        if record.name.startswith("teleutils.core.extractors.")
        and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "missing-*" in warnings[0].getMessage()
