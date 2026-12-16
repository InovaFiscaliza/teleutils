from __future__ import annotations

import inspect
import logging
import traceback

import pytest

from teleutils._logging import format_source_file_for_log, log_operation


class Probe:
    def __init__(self, error=None):
        self.error = error
        self.called = False

    @log_operation
    def extract(self, source_file: str | list[str], *, marker: str = "default"):
        self.called = True
        if self.error is not None:
            raise self.error
        return source_file, marker


class ConsumerProbe(Probe):
    __module__ = "consumer.app"


@pytest.mark.parametrize(
    ("source_file", "expected"),
    [
        ("entrada.csv", "'entrada.csv'"),
        (["entrada.csv"], "'entrada.csv' (1 caminho)"),
        (["a.csv", "b.csv"], "'a.csv' (2 caminhos)"),
        ([], "[] (0 caminhos)"),
        ([None], "None (1 caminho)"),
        ("linha\nnova.csv", "'linha\\nnova.csv'"),
    ],
)
def test_format_source_file_for_log(source_file, expected):
    assert format_source_file_for_log(source_file) == expected


@pytest.mark.parametrize("source_file", ["entrada.csv", ["entrada.csv"], [], [None]])
def test_log_operation_preserves_arguments_and_return_value(caplog, source_file):
    probe = Probe()
    with caplog.at_level(logging.INFO, logger=__name__):
        result = probe.extract(source_file=source_file, marker="custom")

    assert probe.called
    assert result[0] is source_file
    assert result[1] == "custom"
    assert len(caplog.records) == 2
    for record in caplog.records:
        assert "Probe.extract" in record.getMessage()
        assert format_source_file_for_log(source_file) in record.getMessage()
    assert "concluída com sucesso" in caplog.records[-1].getMessage()
    assert "duração:" in caplog.records[-1].getMessage()


def test_log_operation_records_and_reraises_original_exception(caplog):
    error = ValueError("entrada vazia\nJVM stacktrace:\ndetalhes")
    probe = Probe(error)
    with pytest.raises(ValueError) as captured, caplog.at_level(logging.INFO):
        probe.extract([])

    assert probe.called
    assert captured.value is error
    assert len(caplog.records) == 2
    failure = caplog.records[-1]
    assert failure.levelno == logging.ERROR
    assert failure.exc_info is None
    assert "[] (0 caminhos)" in failure.getMessage()
    assert "ValueError: entrada vazia" in failure.getMessage()
    assert "JVM stacktrace" not in caplog.text
    assert "detalhes" not in caplog.text
    assert "concluída com sucesso" not in caplog.text
    assert traceback.extract_tb(captured.value.__traceback__)[-1].name == "extract"


def test_transformer_constructor_enables_traceback(monkeypatch, caplog):
    from unittest.mock import Mock

    from teleutils.core.transformers import transformers

    monkeypatch.setattr(transformers.F, "lit", Mock(return_value=Mock()))
    error = ValueError("primeira linha\nsegunda linha")
    monkeypatch.setattr(transformers, "_check_output_format", Mock(side_effect=error))
    transformer = transformers.CDRTransformer(Mock(), show_traceback=True)

    with pytest.raises(ValueError) as captured:
        transformer.transform_smp_ericsson_gsm("input", "output")
    assert captured.value is error
    failure = next(
        record for record in caplog.records if record.levelno == logging.ERROR
    )
    assert "segunda linha" in failure.getMessage()
    assert failure.exc_info[1] is error


def test_log_operation_uses_implementation_module_for_inherited_method(caplog):
    with caplog.at_level(logging.INFO, logger=__name__):
        ConsumerProbe().extract("entrada.csv")

    assert len(caplog.records) == 2
    assert all(record.name == __name__ for record in caplog.records)


def test_log_operation_preserves_method_metadata_and_signature():
    assert Probe.extract.__name__ == "extract"
    assert inspect.signature(Probe.extract) == inspect.signature(
        Probe.extract.__wrapped__  # type: ignore
    )


def test_dataframe_description_does_not_inspect_input(caplog):
    class DataFrame:
        def __repr__(self):
            raise AssertionError("O logger não deve inspecionar o plano")

    frame = DataFrame()
    with caplog.at_level(logging.INFO):
        assert Probe().extract(frame)[0] is frame
    assert "<DataFrame>" in caplog.text


def test_dataframe_builder_log_does_not_certify_execution(caplog):
    class Extractor:
        @log_operation
        def extract_dataframe(self, source_file):
            return object()

    with caplog.at_level(logging.INFO):
        Extractor().extract_dataframe("input")
    assert "preparado, sem persistência" in caplog.text
    assert "concluída com sucesso" not in caplog.text


@pytest.mark.parametrize("incomplete", [True, False])
def test_none_success_logging_is_opt_in(caplog, incomplete):
    class Extractor:
        @log_operation(none_is_incomplete=incomplete)
        def extract(self, source_file):
            return None

    with caplog.at_level(logging.INFO):
        assert Extractor().extract("input") is None
    assert ("concluída com sucesso" in caplog.text) is not incomplete
    assert "Iniciando operação" in caplog.text
