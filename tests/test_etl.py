import logging
import subprocess
import sys
from dataclasses import FrozenInstanceError
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from teleutils.core.extractors import CDRTextExtractor
from teleutils.core.extractors.schemas import (
    PARQUET_DEFAULT_SCHEMAS,
    TEXT_DEFAULT_SCHEMAS,
)
from teleutils.core.orchestrators import ETLReport, etl, run_etl, run_etl_item


def make_config(prefix="item", schema="stfc_huawei_ngn"):
    return {
        "source_folder": "/Volumes/c/s/v/source/operator/service/type",
        "source_file": "*.gz",
        "schema": schema,
        "extracted_folder": "/Volumes/c/s/v/extracted",
        "transformed_folder": "/Volumes/c/s/v/transformed",
        "output_file_prefix": prefix,
    }


@pytest.fixture
def harness(monkeypatch):
    events = []
    failures = {}

    class Extractor:
        def __init__(self, kind, schemas):
            self.kind = kind
            self.schemas = schemas

        def extract(self, source, target, schema, **metadata):
            events.append(("extract", self.kind, schema, source, target, metadata))
            if ("extract", schema) in failures:
                raise failures["extract", schema]
            return target

        def extract_dataframe(self, source, schema, **metadata):
            events.append(("extract_dataframe", self.kind, schema, source, metadata))
            if ("extract_dataframe", schema) in failures:
                raise failures["extract_dataframe", schema]
            return frame

    class TextExtractor(Extractor, CDRTextExtractor):
        def extract(self, folder, filename, target, schema, **metadata):
            return super().extract((folder, filename), target, schema, **metadata)

        def extract_dataframe(self, folder, filename, schema, **metadata):
            return super().extract_dataframe((folder, filename), schema, **metadata)

    frame = object()
    transformer = SimpleNamespace()

    def method(schema):
        def transform(source, target):
            events.append(("transform", schema, source, target))
            if ("transform", schema) in failures:
                raise failures["transform", schema]
            return target

        return transform

    for schema in (*PARQUET_DEFAULT_SCHEMAS, *TEXT_DEFAULT_SCHEMAS):
        setattr(transformer, f"transform_{schema}", method(schema))
    parquet = Extractor("parquet", dict(PARQUET_DEFAULT_SCHEMAS))
    text = TextExtractor("text", dict(TEXT_DEFAULT_SCHEMAS))
    factory = Mock(return_value=etl._Components((parquet, text), transformer))
    monkeypatch.setattr(etl, "_create_components", factory)
    return SimpleNamespace(
        events=events,
        failures=failures,
        transformer=transformer,
        factory=factory,
        parquet=parquet,
        text=text,
        spark=Mock(),
        frame=frame,
    )


@pytest.mark.parametrize("schema", [*PARQUET_DEFAULT_SCHEMAS, *TEXT_DEFAULT_SCHEMAS])
def test_all_catalog_schemas_select_and_resolve(harness, schema):
    result = run_etl_item(make_config(schema=schema), spark=harness.spark)
    kind = "parquet" if schema in PARQUET_DEFAULT_SCHEMAS else "text"
    assert result.status == "success"
    assert result.index == 0
    assert result.completed_stages == ("extraction", "transformation")
    assert result.error_type is result.error_message is None
    assert harness.events == [
        (
            "extract",
            kind,
            schema,
            (
                "/Volumes/c/s/v/source/operator/service/type/*.gz"
                if kind == "parquet"
                else ("/Volumes/c/s/v/source/operator/service/type", "*.gz")
            ),
            "/Volumes/c/s/v/extracted/item_extracted.parquet",
            {"operator": None, "service": None, "cdr_type": None},
        ),
        (
            "transform",
            schema,
            "/Volumes/c/s/v/extracted/item_extracted.parquet",
            "/Volumes/c/s/v/transformed/item_transformed.parquet",
        ),
    ]
    harness.factory.assert_called_once_with(
        harness.spark, {kind}, materialize_intermediate=True, show_traceback=False
    )
    assert harness.spark.mock_calls == []


def test_metadata_is_forwarded_without_changes(harness):
    config = make_config()
    config.update(operator="custom operator", service="", cdr_type=None)
    run_etl_item(config, spark=harness.spark)
    assert harness.events[0][-1] == {
        "operator": "custom operator",
        "service": "",
        "cdr_type": None,
    }


def test_direct_pipeline_passes_frame_and_ignores_unused_destination(harness):
    config = make_config()
    config["extracted_folder"] = config["source_folder"]
    config["source_file"] = "sub/*.gz"
    result = run_etl_item(config, spark=harness.spark, materialize_intermediate=False)
    assert result.status == "success"
    assert result.paths.extracted_file is None
    assert result.completed_stages == ("extraction", "transformation")
    assert harness.events[0][0] == "extract_dataframe"
    assert harness.events[0][3] == (
        "/Volumes/c/s/v/source/operator/service/type/sub",
        "*.gz",
    )
    assert harness.events[1][0] == "transform"
    assert harness.events[1][2] is harness.frame
    harness.factory.assert_called_once_with(
        harness.spark, {"text"}, materialize_intermediate=False, show_traceback=False
    )


@pytest.mark.parametrize("materialize_intermediate", [True, False])
def test_missing_input_stops_item_and_continues_batch(
    harness, monkeypatch, caplog, materialize_intermediate
):
    method = "extract" if materialize_intermediate else "extract_dataframe"
    original = getattr(harness.text, method)

    def missing_first(source, *args, **kwargs):
        if args[-1] == "stfc_huawei_ngn":
            return None
        return original(source, *args, **kwargs)

    monkeypatch.setattr(harness.text, method, missing_first)
    with caplog.at_level(logging.INFO):
        report = run_etl(
            [make_config(), make_config("next", "stfc_fcdr_vivo")],
            spark=harness.spark,
            materialize_intermediate=materialize_intermediate,
        )

    failed, succeeded = report.items
    assert (failed.status, failed.stage, failed.completed_stages) == (
        "execution_error",
        "extraction",
        (),
    )
    assert failed.error_type == "InputNotFound"
    assert failed.paths.source_file in failed.error_message
    assert succeeded.status == "success"
    assert (report.successes, report.execution_errors, report.validation_errors) == (
        1,
        1,
        0,
    )
    assert not any(
        event[:2] == ("transform", "stfc_huawei_ngn") for event in harness.events
    )
    assert not any(record.exc_info for record in caplog.records)


@pytest.mark.parametrize("stage", ["extract_dataframe", "transform"])
def test_direct_failure_never_certifies_extraction(harness, stage):
    config = make_config()
    del config["extracted_folder"]
    harness.failures[stage, config["schema"]] = ValueError("dados inválidos")
    report = run_etl(
        [config, make_config("next", "stfc_fcdr_vivo")],
        spark=harness.spark,
        materialize_intermediate=False,
    )
    failure, success = report.items
    assert failure.status == "execution_error"
    assert failure.stage == (
        "extraction" if stage == "extract_dataframe" else "pipeline"
    )
    assert failure.completed_stages == ()
    assert failure.error_message == "dados inválidos"
    assert success.status == "success"


def test_direct_destinations_cannot_overwrite_any_source(harness):
    first = make_config("first")
    second = make_config("second")
    second["source_folder"] = (
        "/Volumes/c/s/v/transformed/first_transformed.parquet/input"
    )
    report = run_etl(
        [first, second], spark=harness.spark, materialize_intermediate=False
    )
    assert all(item.stage == "paths" for item in report.items)
    harness.factory.assert_not_called()


@pytest.mark.parametrize("invalid", [None, "false", 0, 1, [], {}])
def test_invalid_materialization_mode_fails_before_initialization(harness, invalid):
    with pytest.raises(TypeError, match="materialize_intermediate"):
        run_etl_item(
            make_config(), spark=harness.spark, materialize_intermediate=invalid
        )
    harness.factory.assert_not_called()


@pytest.mark.parametrize("item", [None, "config", {}, {"schema": []}])
def test_bad_configuration_never_creates_components(harness, item, caplog):
    result = run_etl_item(item, spark=harness.spark)
    assert (result.status, result.stage) == ("validation_error", "configuration")
    assert result.paths is None
    assert result.completed_stages == ()
    assert "Configuração inválida" in caplog.text
    harness.factory.assert_not_called()


@pytest.mark.parametrize(
    "schema", ["unknown", " STFC_HUAWEI_NGN ", "stfc_tropico_claro"]
)
def test_unknown_schema_fails_before_components(harness, schema):
    result = run_etl_item(make_config(schema=schema), spark=harness.spark)
    assert (result.status, result.stage) == ("validation_error", "resolution")
    harness.factory.assert_not_called()


def test_ambiguous_schema_fails_before_components(harness, monkeypatch):
    monkeypatch.setitem(PARQUET_DEFAULT_SCHEMAS, "stfc_huawei_ngn", object())
    result = run_etl_item(make_config(), spark=harness.spark)
    assert result.status == "validation_error"
    assert "ambíguo" in result.error_message
    harness.factory.assert_not_called()


@pytest.mark.parametrize("value", [None, "not callable"])
def test_missing_transformer_is_checked_before_extraction(harness, value):
    harness.transformer.transform_stfc_huawei_ngn = value
    result = run_etl_item(make_config(), spark=harness.spark)
    assert (result.status, result.stage) == ("validation_error", "resolution")
    assert harness.events == []


def test_unavailable_extractor_is_rejected(harness):
    harness.text.schemas.clear()
    result = run_etl_item(make_config(), spark=harness.spark)
    assert (result.status, result.stage) == ("validation_error", "resolution")
    assert harness.events == []


@pytest.mark.parametrize("stage", ["extract", "transform"])
def test_failure_continuity_counts_and_logs(harness, stage, caplog):
    schema = "stfc_fcdr_vivo"
    harness.failures[stage, schema] = ValueError("dados inválidos\nstack frame")
    with caplog.at_level(logging.INFO):
        report = run_etl(
            [
                make_config("first"),
                make_config("failed", schema),
                make_config("last"),
                {"schema": "invalid"},
            ],
            spark=harness.spark,
        )
    assert [item.index for item in report.items] == [0, 1, 2, 3]
    assert [item.status for item in report.items] == [
        "success",
        "execution_error",
        "success",
        "validation_error",
    ]
    failure = report.items[1]
    assert (
        failure.stage == {"extract": "extraction", "transform": "transformation"}[stage]
    )
    assert failure.completed_stages == (() if stage == "extract" else ("extraction",))
    assert failure.error_type == "ValueError"
    assert failure.error_message == "dados inválidos\nstack frame"
    assert (
        report.total
        == report.successes + report.validation_errors + report.execution_errors
        == 4
    )
    assert (report.successes, report.validation_errors, report.execution_errors) == (
        2,
        1,
        1,
    )
    assert "sucessos=2" in caplog.text
    assert "ValueError: dados inválidos" in caplog.text
    assert "stack frame" not in caplog.text
    assert not any(record.exc_info for record in caplog.records)
    harness.factory.assert_called_once()
    if stage == "extract":
        assert not any(event[:2] == ("transform", schema) for event in harness.events)
    with pytest.raises(FrozenInstanceError):
        report.items = ()
    with pytest.raises(FrozenInstanceError):
        failure.status = "success"


def test_initialization_failure_is_reported_for_each_valid_item(harness, caplog):
    harness.factory.side_effect = RuntimeError("sessão indisponível\nstack frame")
    report = run_etl([make_config("a"), {}, make_config("b")], spark=harness.spark)
    assert [item.stage for item in report.items] == [
        "initialization",
        "configuration",
        "initialization",
    ]
    assert report.execution_errors == 2
    assert report.validation_errors == 1
    assert "Falha na inicialização" in caplog.text
    assert "RuntimeError: sessão indisponível" in caplog.text
    assert "stack frame" not in caplog.text
    assert not any(record.exc_info for record in caplog.records)
    assert report.items[0].error_message == "sessão indisponível\nstack frame"
    assert report.items[2].error_message == "sessão indisponível\nstack frame"
    assert harness.events == []


@pytest.mark.parametrize("stage", ["configuration", "resolution", "operation"])
def test_validation_error_logs_first_line_only(harness, monkeypatch, caplog, stage):
    error = ValueError("configuração inválida\nstack frame")
    target = {
        "configuration": "_prepare_config",
        "resolution": "_schema_format",
        "operation": "_resolve_operations",
    }[stage]
    monkeypatch.setattr(etl, target, Mock(side_effect=error))

    result = run_etl_item(make_config(), spark=harness.spark)

    assert result.status == "validation_error"
    assert result.error_message == str(error)
    assert "ValueError: configuração inválida" in caplog.text
    assert "stack frame" not in caplog.text
    assert not any(record.exc_info for record in caplog.records)


@pytest.mark.parametrize("entrypoint", ["batch", "item"])
@pytest.mark.parametrize(
    "stage",
    [
        "configuration",
        "resolution",
        "operation",
        "initialization",
        "extract",
        "transform",
    ],
)
def test_show_traceback_covers_orchestrator_failures(
    harness, monkeypatch, caplog, entrypoint, stage
):
    error = ValueError("primeira linha\nsegunda linha")
    if stage in ("extract", "transform"):
        harness.failures[stage, "stfc_huawei_ngn"] = error
    elif stage == "initialization":
        harness.factory.side_effect = error
    else:
        target = {
            "configuration": "_prepare_config",
            "resolution": "_schema_format",
            "operation": "_resolve_operations",
        }[stage]
        monkeypatch.setattr(etl, target, Mock(side_effect=error))

    if entrypoint == "batch":
        result = run_etl(
            [make_config()], spark=harness.spark, show_traceback=True
        ).items[0]
    else:
        result = run_etl_item(make_config(), spark=harness.spark, show_traceback=True)

    assert result.error_message == str(error)
    failures = [record for record in caplog.records if record.exc_info]
    assert len(failures) == 1
    assert failures[0].exc_info[1] is error
    assert "segunda linha" in failures[0].getMessage()
    if stage not in ("configuration", "resolution"):
        assert harness.factory.call_args.kwargs["show_traceback"] is True


@pytest.mark.parametrize("materialize_intermediate", [False, True])
@pytest.mark.parametrize("show_traceback", [False, True])
def test_component_factory_forwards_traceback(
    monkeypatch, materialize_intermediate, show_traceback
):
    from teleutils.core import extractors, transformers

    spark = Mock()
    transformer = Mock()
    transformer_factory = Mock(return_value=transformer)
    text_factory = Mock()
    parquet_factory = Mock()
    monkeypatch.setattr(transformers, "CDRTransformer", transformer_factory)
    monkeypatch.setattr(extractors, "CDRTextExtractor", text_factory)
    monkeypatch.setattr(extractors, "CDRParquetExtractor", parquet_factory)

    etl._create_components(
        spark,
        {"text", "parquet"},
        materialize_intermediate=materialize_intermediate,
        show_traceback=show_traceback,
    )
    transformer_factory.assert_called_once_with(spark, show_traceback=show_traceback)
    expected_spark = spark if materialize_intermediate else transformer.spark
    for factory in (text_factory, parquet_factory):
        assert factory.call_args.args[0] is expected_spark
        assert factory.call_args.kwargs["show_traceback"] is show_traceback


@pytest.mark.parametrize("show_traceback", [False, True])
def test_path_conflict_message_without_exception(
    harness, monkeypatch, caplog, show_traceback
):
    monkeypatch.setattr(
        etl, "_path_conflicts", Mock(return_value={0: "conflito\nmais detalhes"})
    )
    result = run_etl_item(
        make_config(), spark=harness.spark, show_traceback=show_traceback
    )
    assert result.error_message == "conflito\nmais detalhes"
    record = next(
        record
        for record in caplog.records
        if "Conflito de caminhos" in record.getMessage()
    )
    assert ("mais detalhes" in record.getMessage()) is show_traceback
    assert record.exc_info is None


@pytest.mark.parametrize("exception", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("stage", ["extract", "transform"])
def test_interruptions_propagate(harness, exception, stage):
    harness.failures[stage, "stfc_huawei_ngn"] = exception()
    with pytest.raises(exception):
        run_etl_item(make_config(), spark=harness.spark)


def test_empty_batch_does_not_initialize(harness):
    assert run_etl([], spark=harness.spark) == ETLReport(())
    harness.factory.assert_not_called()


def test_source_folder_can_be_prefixed_with_base_and_week(harness):
    config = make_config()
    config["source_folder"] = "operator/service/type"
    original_config = config.copy()

    report = run_etl(
        [config],
        spark=harness.spark,
        base_folder="/Volumes/c/s/v/cdr/",
        week_dir="2026-W01",
    )

    assert report.items[0].paths.source_file == (
        "/Volumes/c/s/v/cdr/2026-W01/operator/service/type/*.gz"
    )
    assert report.items[0].paths.transformed_file == (
        "/Volumes/c/s/v/transformed/2026-w01_item_transformed.parquet"
    )
    assert config == original_config


@pytest.mark.parametrize("prefix", [None, "", " ", " item", 1, "<missing>"])
def test_week_prefix_does_not_hide_invalid_output_file_prefix(harness, prefix):
    config = make_config()
    config["source_folder"] = "operator/service/type"
    if prefix == "<missing>":
        del config["output_file_prefix"]
    else:
        config["output_file_prefix"] = prefix

    report = run_etl(
        [config],
        spark=harness.spark,
        base_folder="/Volumes/c/s/v/cdr/",
        week_dir="2026-W01",
    )

    item = report.items[0]
    assert item.status == "validation_error"
    assert item.stage == "configuration"
    assert "output_file_prefix" in item.error_message
    harness.factory.assert_not_called()
    assert harness.events == []


@pytest.mark.parametrize(
    "storage,base,expected",
    [
        (
            "databricks",
            "/Volumes/c/s/v/cdr/",
            "/Volumes/c/s/v/cdr/2026-W01/operator/service/type/*.gz",
        ),
        (
            "local",
            "/dados/cdr/",
            "file:///dados/cdr/2026-W01/operator/service/type/*.gz",
        ),
    ],
)
def test_single_item_can_prefix_source_folder(harness, storage, base, expected):
    config = make_config()
    config["source_folder"] = "operator/service/type"
    if storage == "local":
        config.update(
            storage_type="local",
            extracted_folder="/dados/extracted",
            transformed_folder="/dados/transformed",
        )
    original_config = config.copy()

    result = run_etl_item(
        config, spark=harness.spark, base_folder=base, week_dir="2026-W01"
    )

    assert result.status == "success"
    assert result.index == 0
    assert result.paths.source_file == expected
    assert harness.events[0][3] == tuple(expected.rsplit("/", 1))
    assert config == original_config


@pytest.mark.parametrize(
    "kwargs,error,message",
    [
        ({"base_folder": "/Volumes/c/s/v/cdr"}, ValueError, "informados em conjunto"),
        ({"week_dir": "2026-W01"}, ValueError, "informados em conjunto"),
        ({"base_folder": "", "week_dir": "week"}, ValueError, "base_folder"),
        ({"base_folder": "/Volumes/c/s/v", "week_dir": ""}, ValueError, "week_dir"),
        ({"base_folder": 1, "week_dir": "week"}, TypeError, "base_folder"),
        ({"base_folder": "/Volumes/c/s/v", "week_dir": 1}, TypeError, "week_dir"),
    ],
)
def test_single_item_reuses_prefix_argument_validation(harness, kwargs, error, message):
    with pytest.raises(error, match=message):
        run_etl_item(make_config(), spark=harness.spark, **kwargs)
    harness.factory.assert_not_called()
    assert harness.events == []


@pytest.mark.parametrize(
    "kwargs", [{"base_folder": "/Volumes/c/s/v/cdr"}, {"week_dir": "2026-W01"}]
)
def test_source_folder_prefix_arguments_must_be_provided_together(
    harness, kwargs, caplog
):
    with pytest.raises(ValueError, match="informados em conjunto"):
        run_etl([make_config()], spark=harness.spark, **kwargs)
    assert "base_folder e week_dir" in caplog.text
    harness.factory.assert_not_called()


@pytest.mark.parametrize("configs", [None, {}, "item", b"item", iter([])])
def test_invalid_batch_container_is_logged_and_raised(harness, configs, caplog):
    with pytest.raises(TypeError, match="sequência"):
        run_etl(configs, spark=harness.spark)
    assert "configs deve ser" in caplog.text
    harness.factory.assert_not_called()


def test_duplicate_prefixes_with_distinct_destinations_can_run(harness):
    first, second = make_config("repeated"), make_config("repeated")
    second["extracted_folder"] = "/Volumes/c/s/other/extracted"
    second["transformed_folder"] = "/Volumes/c/s/other/transformed"
    report = run_etl([first, make_config("independent"), second], spark=harness.spark)
    assert report.successes == 3
    assert len(harness.events) == 6


def test_duplicate_prefixes_with_same_destinations_still_conflict(harness):
    configs = [make_config("same"), make_config("same")]
    report = run_etl(configs, spark=harness.spark)
    assert [item.stage for item in report.items] == ["paths", "paths"]
    harness.factory.assert_not_called()


@pytest.mark.parametrize("case", ["nested", "source", "volume-case", "slashes"])
def test_conflicting_items_rejected_and_independent_item_runs(harness, case):
    first, second = make_config("a"), make_config("b")
    if case == "nested":
        second["transformed_folder"] = (
            "/Volumes/c/s/v/extracted/a_extracted.parquet/sub"
        )
    elif case == "source":
        second["source_folder"] = "/Volumes/c/s/v/transformed/a_transformed.parquet/sub"
    elif case == "volume-case":
        second["extracted_folder"] = "/Volumes/C/S/V/extracted/a_extracted.parquet/sub"
    else:
        second["extracted_folder"] = "/Volumes/c/s/v//extracted/a_extracted.parquet/sub"
    report = run_etl([first, second, make_config("independent")], spark=harness.spark)
    assert [item.status for item in report.items] == [
        "validation_error",
        "validation_error",
        "success",
    ]
    assert [item.stage for item in report.items[:2]] == ["paths", "paths"]
    assert len(harness.events) == 2
    assert "independent" in harness.events[0][4]


def test_own_output_cannot_overlap_input(harness):
    config = make_config()
    config["extracted_folder"] = config["source_folder"]
    assert run_etl_item(config, spark=harness.spark).stage == "paths"
    harness.factory.assert_not_called()


def test_similar_sibling_paths_are_not_conflicts(harness):
    first, second = make_config("a"), make_config("ab")
    assert run_etl([first, second], spark=harness.spark).successes == 2


def test_all_operations_are_resolved_before_any_extraction(harness, monkeypatch):
    resolve = etl._resolve_operations
    events = []

    def track(components, schema):
        assert harness.events == []
        events.append(schema)
        return resolve(components, schema)

    monkeypatch.setattr(etl, "_resolve_operations", track)
    run_etl([make_config("a"), make_config("b")], spark=harness.spark)
    assert len(events) == 2


def test_public_import_has_no_spark_or_logging_side_effects():
    code = """
import logging
import sys
root = logging.getLogger()
before = list(root.handlers)
import teleutils.core.orchestrators as api
assert set(api.__all__) == {
    'ConfigPaths', 'build_config_paths',
    'list_databricks_files', 'load_etl_configs',
    'ETLItemResult',
    'ETLReport', 'print_etl_report', 'run_etl', 'run_etl_item'
}
assert 'pyspark' not in sys.modules
assert 'teleutils.core.transformers' not in sys.modules
assert root.handlers == before
"""
    subprocess.run(
        [sys.executable, "-c", code], check=True, capture_output=True, text=True
    )


def as_local(config):
    return {
        **config,
        "storage_type": "local",
        **{
            key: config[key].replace("/Volumes/c/s/v/", "/dados/", 1)
            for key in (
                "source_folder",
                "extracted_folder",
                "transformed_folder",
            )
        },
    }


@pytest.mark.parametrize("case", ["nested", "source", "slashes"])
def test_local_conflicts_before_writes(harness, case):
    first, second = as_local(make_config("a")), as_local(make_config("b"))
    if case == "nested":
        second["transformed_folder"] = "/dados/extracted/a_extracted.parquet/sub"
    elif case == "source":
        second["source_folder"] = "/dados/transformed/a_transformed.parquet/sub"
    else:
        second["extracted_folder"] = "/dados//extracted/a_extracted.parquet///sub"
    report = run_etl([first, second], spark=harness.spark)
    assert [item.stage for item in report.items] == ["paths", "paths"]
    assert report.validation_errors == 2
    harness.factory.assert_not_called()
    assert harness.events == []


def test_mixed_storage_batch_reuses_components_and_keeps_results(harness):
    configs = [
        make_config(),
        as_local(make_config("local")),
        as_local(make_config("invalid")),
    ]
    configs[2]["storage_type"] = "s3a"
    report = run_etl(configs, spark=harness.spark)
    assert [item.status for item in report.items] == [
        "success",
        "success",
        "validation_error",
    ]
    assert report.items[0].paths.source_file.startswith("/Volumes/")
    assert report.items[1].paths.source_file.startswith("file:///")
    assert harness.events[2][3][0].startswith("file:///")
    assert harness.events[3][3].startswith("file:///")
    harness.factory.assert_called_once()
    assert (
        report.total
        == report.successes + report.validation_errors + report.execution_errors
    )


@pytest.mark.parametrize("storage", ["databricks", "local"])
def test_execution_failures_keep_processing_for_each_storage(harness, storage):
    configs = [make_config("fail", "stfc_fcdr_vivo"), make_config("success")]
    if storage == "local":
        configs = [as_local(config) for config in configs]
    harness.failures["transform", "stfc_fcdr_vivo"] = RuntimeError("synthetic failure")
    report = run_etl(configs, spark=harness.spark)
    assert [item.status for item in report.items] == ["execution_error", "success"]
    assert report.items[0].completed_stages == ("extraction",)


@pytest.mark.parametrize(
    "left,right,expected",
    [
        ("file:///a", "file:///ab", False),
        ("file:///a", "file:///a/b", True),
        ("file:///", "file:///a", True),
        ("file:///a%20b", "file:///a b", False),
        ("file:///a#b", "file:///a#b/c", True),
    ],
)
def test_overlap_respects_local_literal_names(left, right, expected):
    assert etl._overlap(left, right) is expected


@pytest.mark.parametrize(
    "left,right,expected",
    [
        ("/Volumes/c/s/v/a", "/Volumes/C/S/V/a/b", True),
        ("/Volumes/c/s/v/A", "/Volumes/c/s/v/a", False),
        ("/Volumes/c/s/v/a", "/Volumes/c/s/other/a", False),
        ("/Volumes/c/s/v/a", "file:///Volumes/c/s/v/a/b", True),
        ("file:///Volumes/c/s", "/Volumes/C/S/v/a", True),
        ("file:///", "/Volumes/c/s/v/a", True),
        ("/Volumes/c/s/v/a", "file:///dados/a", False),
    ],
)
def test_volume_overlap(left, right, expected):
    assert etl._overlap(left, right) is expected
    assert etl._overlap(right, left) is expected


def test_volume_and_local_source_conflict_before_writes(harness):
    volume = {
        **make_config("a"),
        "storage_type": "databricks",
        "source_folder": "/Volumes/c/s/v/source",
        "extracted_folder": "/Volumes/c/s/v/extracted",
        "transformed_folder": "/Volumes/c/s/v/transformed",
    }
    local = as_local(make_config("b"))
    local["source_folder"] = "/Volumes/C/S/V/transformed/a_transformed.parquet/sub"
    report = run_etl([volume, local], spark=harness.spark)
    assert [item.stage for item in report.items] == ["paths", "paths"]
    harness.factory.assert_not_called()


@pytest.mark.parametrize("materialize", [True, False])
@pytest.mark.parametrize("schema", ["stfc_huawei_ngn", "stfc_italtel_ngn_tim"])
def test_volume_paths_are_forwarded_to_extractors_and_transformer(
    harness, materialize, schema
):
    config = {
        **make_config(schema=schema),
        "storage_type": "databricks",
        "source_folder": "operator/service/type",
        "extracted_folder": "/Volumes/c/s/v/extracted",
        "transformed_folder": "/Volumes/c/s/v/transformed",
    }
    result = run_etl_item(
        config,
        spark=harness.spark,
        base_folder="/Volumes/c/s/v",
        week_dir="week",
        materialize_intermediate=materialize,
    )
    assert result.status == "success"
    assert result.paths.source_file == "/Volumes/c/s/v/week/operator/service/type/*.gz"
    assert result.paths.transformed_file == (
        "/Volumes/c/s/v/transformed/week_item_transformed.parquet"
    )
    assert harness.events[-1][3] == result.paths.transformed_file
