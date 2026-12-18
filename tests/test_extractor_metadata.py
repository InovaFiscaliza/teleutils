from __future__ import annotations

import gzip
import logging
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from teleutils.core.extractors._extractors_utils import (
    SOURCE_PATH_COLUMN,
    add_source_metadata,
    validate_metadata_arguments,
)


@pytest.fixture(scope="module")
def spark():
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("SPARK_LOCAL_IP", "127.0.0.1")
        environment.setenv("PYSPARK_PYTHON", sys.executable)
        session = (
            SparkSession.builder.master("local[2]")
            .appName("teleutils-extractor-metadata-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        try:
            yield session
        finally:
            session.stop()


@pytest.mark.parametrize("name", ["operator", "service", "cdr_type"])
@pytest.mark.parametrize("value,error_type", [(1, TypeError), ("  ", ValueError)])
def test_metadata_arguments_reject_invalid_values(name, value, error_type):
    arguments = {"operator": "", "service": "", "cdr_type": ""}
    arguments[name] = value
    with pytest.raises(error_type):
        validate_metadata_arguments(**arguments)


def test_metadata_arguments_accept_custom_names():
    validate_metadata_arguments("nova prestadora", "novo servico", "tipo personalizado")
    validate_metadata_arguments(None, "", None)


@pytest.mark.parametrize(
    "path",
    [
        "file:///base/op/voz/cdr/arquivo%20%2B@.csv",
        "hdfs://host:8020/base/op/voz/cdr/arquivo%20%2B@.csv",
        "/base/op/voz/cdr/arquivo%20%2B@.csv",
    ],
)
def test_metadata_infers_directories_and_decodes_filename(spark, path):
    df = spark.createDataFrame([(path,)], [SOURCE_PATH_COLUMN])
    result = add_source_metadata(df, "custom").first().asDict()
    assert result == {
        "prestadora": "op",
        "servico": "voz",
        "tipo_cdr": "cdr",
        "esquema": "custom",
        "arquivo_origem": "arquivo +@.csv",
    }


def test_metadata_arguments_override_short_path(spark, monkeypatch):
    df = spark.createDataFrame([("/arquivo+.csv",)], [SOURCE_PATH_COLUMN])
    with monkeypatch.context() as checks:

        def unexpected_collect(*args, **kwargs):
            raise AssertionError("Argumentos completos não devem validar diretórios.")

        checks.setattr(type(df), "collect", unexpected_collect)
        result_df = add_source_metadata(
            df, "custom", operator="op", service="voz", cdr_type="cdr"
        )
    result = result_df.first()
    assert (result.prestadora, result.servico, result.tipo_cdr) == ("op", "voz", "cdr")
    assert result.arquivo_origem == "arquivo+.csv"


def test_metadata_only_infers_missing_fields(spark):
    df = spark.createDataFrame([("/voz/cdr/arquivo.csv",)], [SOURCE_PATH_COLUMN])
    result = add_source_metadata(df, "custom", operator="op").first()
    assert (result.prestadora, result.servico, result.tipo_cdr) == ("op", "voz", "cdr")


def test_metadata_fills_null_existing_origin_from_path(spark):
    df = spark.createDataFrame(
        [
            ("/base/op/voz/cdr/inferido.csv", None),
            ("/base/op/voz/cdr/outro.csv", "mantido.csv"),
        ],
        f"{SOURCE_PATH_COLUMN} string, arquivo_origem string",
    )
    result = add_source_metadata(
        df, "custom", operator="op", service="voz", cdr_type="cdr"
    )

    assert [row.arquivo_origem for row in result.collect()] == [
        "inferido.csv",
        "mantido.csv",
    ]


def test_metadata_rejects_missing_directory_without_uri_authority_fallback(spark):
    df = spark.createDataFrame(
        [("hdfs://host/voz/cdr/arquivo.csv",)], [SOURCE_PATH_COLUMN]
    )
    with pytest.raises(ValueError, match="prestadora"):
        add_source_metadata(df, "custom")


def test_content_type_overrides_argument_and_skips_type_inference(spark, caplog):
    df = spark.createDataFrame(
        [
            ("/arquivo.csv", "aTSRecord"),
            ("/arquivo.csv", "iBCFRecord"),
            ("/arquivo.csv", None),
        ],
        f"{SOURCE_PATH_COLUMN} string, _tipo_cdr string",
    )
    with caplog.at_level(logging.INFO):
        result = add_source_metadata(
            df, "custom", operator="op", service="voz", cdr_type="ignored"
        )
    assert [row.tipo_cdr for row in result.collect()] == [
        "aTSRecord",
        "iBCFRecord",
        None,
    ]
    assert "_tipo_cdr encontrada" in caplog.text
    assert "ignorado" in caplog.text
    assert SOURCE_PATH_COLUMN not in result.columns


@pytest.mark.parametrize("read_as_text", [True, False])
@pytest.mark.parametrize("source_mode", ["file", "glob"])
def test_text_readers_select_files_and_preserve_origins(
    spark, tmp_path, read_as_text, source_mode
):
    from teleutils.core.extractors import CDRTextExtractor
    from teleutils.core.extractors.schemas import CDRTextSchema

    folder = tmp_path / "op" / "voz" / "cdr"
    folder.mkdir(parents=True)
    first = folder / "primeiro@#+%.gz"
    second = folder / "segundo@.gz"
    first.write_bytes(gzip.compress(b"primeiro\n"))
    second.write_bytes(gzip.compress(b"segundo\n"))
    (folder / "_ignorado.gz").write_bytes(gzip.compress(b"oculto\n"))
    (folder / "ignorado.txt").write_text("fora do glob\n", encoding="utf-8")
    (folder / "pasta.gz").mkdir()
    (folder / "pasta.gz" / "ignorado.txt").write_text("pasta não é arquivo\n")
    schema = CDRTextSchema(
        "custom",
        ",",
        None,
        False,
        None,
        (0,),
        (),
        ("payload",),
        "test",
        read_as_text=read_as_text,
    )
    extractor = CDRTextExtractor(spark, {"custom": schema})
    result = extractor.extract_dataframe(
        source_folder=folder.as_uri(),
        source_file=first.name if source_mode == "file" else "*.gz",
        cdr_schema="custom",
    )
    records = result.collect()
    actual = {row.payload: row.arquivo_origem for row in records}
    expected = {"primeiro": first.name}
    if source_mode != "file":
        expected["segundo"] = second.name
    assert actual == expected
    assert len(records) == len(expected)
    assert {(row.prestadora, row.servico, row.tipo_cdr) for row in records} == {
        ("op", "voz", "cdr")
    }


@pytest.mark.parametrize("format_name", ["csv", "rdd", "parquet"])
@pytest.mark.parametrize("metadata_mode", ["inferred", "explicit", "content"])
@pytest.mark.parametrize("materialized", [True, False])
def test_extractors_share_metadata_contract(
    spark, tmp_path, format_name, metadata_mode, materialized, caplog, monkeypatch
):
    from teleutils.core.extractors.parquet_extractors import CDRParquetExtractor
    from teleutils.core.extractors.schemas import CDRParquetSchema, CDRTextSchema
    from teleutils.core.extractors.text_extractors import CDRTextExtractor

    folder = tmp_path / "op" / "voz" / "cdr"
    folder.parent.mkdir(parents=True)
    target = str(tmp_path / "output")
    has_content_type = metadata_mode == "content"
    if format_name == "parquet":
        values = [("hello", "aTSRecord")] if has_content_type else [("hello",)]
        fields = (
            "value string, record_type string" if has_content_type else "value string"
        )
        spark.createDataFrame(values, fields).write.parquet(str(folder))
        mapping = (("value", "payload"),)
        if has_content_type:
            mapping += (("record_type", "_tipo_cdr"),)
        schema = CDRParquetSchema("custom", mapping, "test")
        extractor = CDRParquetExtractor(spark, {"custom": schema})
        sources = (str(folder),)
    else:
        folder.mkdir()
        path = folder / "entrada@+%.txt"
        content = "hello"
        indices = (1,) if format_name == "rdd" else (0,)
        sizes = (5,) if format_name == "rdd" else ()
        names = ("payload",)
        if has_content_type:
            content += "aTSRecord" if format_name == "rdd" else ",aTSRecord"
            indices += (6,) if format_name == "rdd" else (1,)
            sizes += (9,) if format_name == "rdd" else ()
            names += ("_tipo_cdr",)
        path.write_text(content + "\n", encoding="utf-8")
        schema = CDRTextSchema(
            name="custom",
            delimiter=",",
            schema=None,
            has_header=False,
            lines_to_keep=None,
            column_indices=indices,
            column_sizes=sizes,
            column_names=names,
            job_description="test",
            read_as_text=format_name == "rdd",
        )
        extractor = CDRTextExtractor(spark, {"custom": schema})
        sources = (str(folder), path.name)
    arguments = {}
    expected = ("op", "voz", "cdr", "custom")
    if metadata_mode != "inferred":
        arguments = {
            "operator": "explicit",
            "service": "custom service",
            "cdr_type": "custom type",
        }
        expected = ("explicit", "custom service", "custom type", "custom")
    if has_content_type:
        expected = (expected[0], expected[1], "aTSRecord", "custom")
    with caplog.at_level(logging.INFO):
        if materialized:
            assert extractor.extract(*sources, target, "custom", **arguments) == target
            frame = spark.read.parquet(target)
        else:
            from pyspark.sql.readwriter import DataFrameWriter

            def reject_write(*args, **kwargs):
                pytest.fail("extract_dataframe não pode gravar Parquet")

            monkeypatch.setattr(DataFrameWriter, "parquet", reject_write)
            frame = extractor.extract_dataframe(*sources, "custom", **arguments)
            assert frame.sparkSession is spark
    result = frame.first()
    assert result.payload == "hello"
    assert (
        result.prestadora,
        result.servico,
        result.tipo_cdr,
        result.esquema,
    ) == expected
    assert "_tipo_cdr" not in result.asDict()
    if has_content_type:
        assert "_tipo_cdr encontrada" in caplog.text
    assert SOURCE_PATH_COLUMN not in result.asDict()
    if format_name == "parquet":
        assert result.arquivo_origem.startswith("part-")
    else:
        assert result.arquivo_origem == path.name


@pytest.mark.parametrize("physical_metadata", [False, True])
def test_parquet_file_origin_uses_metadata_without_shadowing(
    spark, tmp_path, monkeypatch, physical_metadata
):
    from pyspark.sql import functions as F

    from teleutils.core.extractors import CDRParquetExtractor
    from teleutils.core.extractors.schemas import CDRParquetSchema

    source = tmp_path / "op" / "voz" / "cdr"
    if physical_metadata:
        spark.createDataFrame(
            [("hello", "data")], "value string, _metadata string"
        ).write.parquet(str(source))
    else:
        spark.createDataFrame([("hello",)], "value string").write.parquet(str(source))

        def unsupported():
            pytest.fail(
                "input_file_name não deve ser usado sem coluna _metadata física"
            )

        monkeypatch.setattr(F, "input_file_name", unsupported)
    schema = CDRParquetSchema("custom", (("value", "payload"),), "test")
    frame = CDRParquetExtractor(spark, {"custom": schema}).extract_dataframe(
        str(source), "custom"
    )
    result = frame.first()
    assert result.payload == "hello"
    assert result.arquivo_origem.startswith("part-")
    assert (result.prestadora, result.servico, result.tipo_cdr) == ("op", "voz", "cdr")


@pytest.mark.parametrize("case_sensitive", ["false", "true"])
@pytest.mark.parametrize("header", ["metadata_content", "_metadata", "_METADATA"])
def test_csv_file_origin_with_physical_metadata_column(
    spark, tmp_path, header, case_sensitive
):
    from teleutils.core.extractors import CDRTextExtractor
    from teleutils.core.extractors.schemas import CDRTextSchema

    (tmp_path / "records.csv").write_text(f"{header}\nhello\n", encoding="utf-8")
    schema = CDRTextSchema(
        "custom", ",", None, True, None, (0,), (), ("payload",), "test"
    )
    previous = spark.conf.get("spark.sql.caseSensitive")
    spark.conf.set("spark.sql.caseSensitive", case_sensitive)
    try:
        frame = CDRTextExtractor(spark, {"custom": schema}).extract_dataframe(
            str(tmp_path),
            "records.csv",
            "custom",
            operator="op",
            service="voz",
            cdr_type="cdr",
        )
        result = frame.first()
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)
    assert result.payload == "hello"
    assert result.arquivo_origem == "records.csv"
    assert SOURCE_PATH_COLUMN not in result.asDict()


def test_source_path_expression_without_case_sensitive_config(
    spark, tmp_path, monkeypatch
):
    """Verifica a extração quando a configuração de sensibilidade não está disponível."""
    from pyspark.sql import functions as F

    from teleutils.core.extractors._extractors_utils import source_path_expression

    source = tmp_path / "entrada"
    spark.createDataFrame([("hello",)], "value string").write.parquet(str(source))

    df = spark.read.parquet(str(source))

    original_get = spark.conf.get

    def simulated_get(key, default=None):
        if key == "spark.sql.caseSensitive":
            raise RuntimeError(
                "[CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION] "
                "Configuration spark.sql.caseSensitive is not available."
            )
        return original_get(key, default)

    monkeypatch.setattr(spark.conf, "get", simulated_get)

    result = (
        df.withColumn(
            "__teleutils_source_path",
            source_path_expression(df),
        )
        .select(F.col("__teleutils_source_path"))
        .first()
    )

    assert result[0]


def test_source_path_expression_with_physical_metadata_and_unavailable_config(
    spark, tmp_path, monkeypatch
):
    """Verifica o tratamento de uma coluna física _metadata no Spark Connect.

    Quando a configuração spark.sql.caseSensitive não está disponível,
    uma coluna física chamada exatamente _metadata representa uma colisão
    conhecida com a coluna virtual de metadados.

    Nesse cenário, a função deve registrar a incompatibilidade
    explicitamente, sem recorrer a input_file_name().
    """
    import pytest
    from pyspark.sql import functions as F

    from teleutils.core.extractors._extractors_utils import (
        source_path_expression,
    )

    # Cria um Parquet contendo uma coluna física chamada _metadata.
    source = tmp_path / "entrada"

    spark.createDataFrame(
        [("hello", "dados")],
        "value string, _metadata string",
    ).write.parquet(str(source))

    df = spark.read.parquet(str(source))

    # Confirma que a coluna física existe no DataFrame.
    assert "_metadata" in df.columns

    original_get = spark.conf.get

    # Simula a indisponibilidade da configuração no Spark Connect.
    def simulated_get(key, default=None):
        if key == "spark.sql.caseSensitive":
            raise RuntimeError(
                "[CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION] "
                "Configuration spark.sql.caseSensitive is not available."
            )
        return original_get(key, default)

    monkeypatch.setattr(spark.conf, "get", simulated_get)

    # Garante que o fallback incompatível não seja utilizado.
    def unsupported_input_file_name():
        pytest.fail(
            "input_file_name não deve ser utilizado quando "
            "spark.sql.caseSensitive está indisponível."
        )

    monkeypatch.setattr(
        F,
        "input_file_name",
        unsupported_input_file_name,
    )

    # A colisão conhecida deve produzir uma mensagem explícita.
    # Não basta propagar o erro original da configuração Spark.
    with pytest.raises(
        RuntimeError,
        match="coluna física _metadata",
    ):
        source_path_expression(df)


def test_missing_inferred_metadata_fails_before_writing(spark, tmp_path, monkeypatch):
    from teleutils.core.extractors.schemas import CDRTextSchema
    from teleutils.core.extractors.text_extractors import CDRTextExtractor

    source = tmp_path / "entrada.csv"
    source.write_text("hello\n", encoding="utf-8")
    schema = CDRTextSchema(
        "custom", ",", None, False, None, (0,), (), ("payload",), "test"
    )
    original_col = F.col
    monkeypatch.setattr(
        F,
        "col",
        lambda name: (
            F.lit("file:///arquivo.csv")
            if name == "_metadata.file_path"
            else original_col(name)
        ),
    )
    target = tmp_path / "output"
    with pytest.raises(ValueError, match="prestadora"):
        CDRTextExtractor(spark, {"custom": schema}).extract(
            source_folder=str(tmp_path),
            source_file=source.name,
            target_file=str(target),
            cdr_schema="custom",
        )
    assert not target.exists()
