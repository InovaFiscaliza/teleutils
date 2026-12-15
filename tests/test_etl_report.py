import pytest

from teleutils.core.orchestrators import (
    ConfigPaths,
    ETLItemResult,
    ETLReport,
    print_etl_report,
)


def test_print_empty_report(capsys):
    assert print_etl_report(ETLReport(())) is None
    assert capsys.readouterr().out == (
        "=" * 60
        + "\nRELATÓRIO ETL\n"
        + "=" * 60
        + "\nTotal de itens:       0\n"
        + "Sucessos:             0\n"
        + "Erros de validação:   0\n"
        + "Erros de execução:    0\n"
        + "\nNenhum item processado.\n"
    )


def test_direct_report_shows_no_intermediate_and_pipeline_failure(capsys):
    item = ETLItemResult(
        0,
        "schema",
        ConfigPaths("schema", "source", None, "target"),
        "execution_error",
        "pipeline",
        error_type="RuntimeError",
        error_message="falha durante execução",
    )
    print_etl_report(item)
    output = capsys.readouterr().out
    assert "não materializado (modo direto)" in output
    assert "Etapa:                pipeline" in output
    assert "Etapas concluídas:    -" in output


def test_print_report_includes_success_and_failure_details(capsys):
    paths = ConfigPaths("schema", "/Volumes/c/s/v/input/*", "extracted", "transformed")
    report = ETLReport(
        (
            ETLItemResult(
                0,
                "schema",
                paths,
                "success",
                "completed",
                ("extraction", "transformation"),
            ),
            ETLItemResult(
                1,
                None,
                None,
                "validation_error",
                "configuration",
                error_type="ValueError",
                error_message="configuração inválida",
            ),
            ETLItemResult(
                2,
                "schema",
                paths,
                "execution_error",
                "transformation",
                ("extraction",),
                "RuntimeError",
                "falha na transformação",
            ),
        )
    )

    print_etl_report(report)
    output = capsys.readouterr().out
    assert "Total de itens:       3" in output
    assert "Sucessos:             1" in output
    assert "Erros de validação:   1" in output
    assert "Erros de execução:    1" in output
    assert output.index("Item:                 0") < output.index(
        "Item:                 1"
    )
    assert output.index("Item:                 1") < output.index(
        "Item:                 2"
    )
    assert "Schema:               -" in output
    assert "Status:               validation_error" in output
    assert "Etapa:                configuration" in output
    assert "Etapas concluídas:    -" in output
    assert "Etapas concluídas:    extraction, transformation" in output
    assert "Etapas concluídas:    extraction\n" in output
    assert "Origem:               /Volumes/c/s/v/input/*" in output
    assert "Parquet extraído:     extracted" in output
    assert "Parquet transformado: transformed" in output
    assert "Tipo do erro:         ValueError" in output
    assert "Mensagem do erro:     configuração inválida" in output
    assert "Tipo do erro:         RuntimeError" in output
    assert "Mensagem do erro:     falha na transformação" in output


@pytest.mark.parametrize(
    ("message", "first_line"),
    [
        (
            "[CAST_INVALID_INPUT] The value 'FFFF09' of the type \"STRING\" "
            'cannot be cast to "INT" because it is malformed. Correct the value '
            "as per the syntax, or change its target type. Use `try_cast` to "
            "tolerate malformed input and return NULL instead. SQLSTATE: 22018"
            "\n\nJVM stacktrace:\nstack frame",
            "[CAST_INVALID_INPUT] The value 'FFFF09' of the type \"STRING\" "
            'cannot be cast to "INT" because it is malformed. Correct the value '
            "as per the syntax, or change its target type. Use `try_cast` to "
            "tolerate malformed input and return NULL instead. SQLSTATE: 22018",
        ),
        ("  falha  \r\nstack frame", "  falha  "),
        ("\nstack frame", ""),
        ("", ""),
        ("falha única", "falha única"),
    ],
)
@pytest.mark.parametrize("as_report", [False, True])
@pytest.mark.parametrize("status", ["validation_error", "execution_error"])
def test_error_message_prints_only_first_line_and_preserves_original(
    capsys, message, first_line, as_report, status
):
    item = ETLItemResult(
        0, "schema", None, status, "configuration", error_message=message
    )
    print_etl_report(ETLReport((item,)) if as_report else item)
    output = capsys.readouterr().out
    assert output.endswith(f"Mensagem do erro:     {first_line}\n")
    assert "JVM stacktrace" not in output
    assert "stack frame" not in output
    assert item.error_message == message


@pytest.mark.parametrize("as_report", [False, True])
@pytest.mark.parametrize("message", ["linha 1\nlinha 2", "\nstack frame", "", "única"])
def test_full_message_is_printed_without_altering_result(capsys, as_report, message):
    item = ETLItemResult(
        0, "schema", None, "execution_error", "extraction", error_message=message
    )
    print_etl_report(ETLReport((item,)) if as_report else item, show_traceback=True)
    assert capsys.readouterr().out.endswith(f"Mensagem do erro:     {message}\n")
    assert item.error_message == message


def test_only_errors_filters_details_but_not_counts(capsys):
    report = ETLReport(
        (
            ETLItemResult(0, "ok", None, "success", "completed"),
            ETLItemResult(1, None, None, "validation_error", "configuration"),
            ETLItemResult(
                2,
                "failed",
                None,
                "execution_error",
                "extraction",
                error_message="falha\nmais detalhes",
            ),
        )
    )
    print_etl_report(report, only_errors=True, show_traceback=True)
    output = capsys.readouterr().out
    assert "Total de itens:       3" in output
    assert "Sucessos:             1" in output
    assert "Erros de validação:   1" in output
    assert "Erros de execução:    1" in output
    assert "Item:                 0" not in output
    assert "Mensagem do erro:     falha\nmais detalhes" in output
    assert output.index("Item:                 1") < output.index(
        "Item:                 2"
    )


def test_only_errors_on_success_and_empty_report(capsys):
    item = ETLItemResult(4, "schema", None, "success", "completed")
    print_etl_report(item, only_errors=True)
    output = capsys.readouterr().out
    assert "Sucessos:             1" in output
    assert "Item:                 4" not in output
    print_etl_report(ETLReport(()), only_errors=True)
    assert "Nenhum item processado." in capsys.readouterr().out


@pytest.mark.parametrize(
    "item,counts",
    [
        (
            ETLItemResult(
                7,
                "schema",
                ConfigPaths("schema", "source", "extracted", "transformed"),
                "success",
                "completed",
                ("extraction", "transformation"),
            ),
            (1, 0, 0),
        ),
        (
            ETLItemResult(
                3,
                None,
                None,
                "validation_error",
                "configuration",
                error_type="ValueError",
                error_message="configuração inválida",
            ),
            (0, 1, 0),
        ),
        (
            ETLItemResult(
                5,
                "schema",
                None,
                "execution_error",
                "transformation",
                ("extraction",),
                "RuntimeError",
                "falha",
            ),
            (0, 0, 1),
        ),
    ],
)
def test_print_single_item_matches_one_item_report(capsys, item, counts):
    assert print_etl_report(item) is None
    single_output = capsys.readouterr().out
    print_etl_report(ETLReport((item,)))
    assert single_output == capsys.readouterr().out
    assert "Total de itens:       1" in single_output
    assert f"Sucessos:             {counts[0]}" in single_output
    assert f"Erros de validação:   {counts[1]}" in single_output
    assert f"Erros de execução:    {counts[2]}" in single_output
    assert f"Item:                 {item.index}" in single_output
    assert f"Status:               {item.status}" in single_output
    if item.error_message is not None:
        assert f"Mensagem do erro:     {item.error_message}" in single_output
    if item.paths is not None:
        assert f"Origem:               {item.paths.source_file}" in single_output


@pytest.mark.parametrize("value", [None, [], {}])
def test_print_report_rejects_invalid_input_before_printing(capsys, caplog, value):
    with pytest.raises(TypeError, match="ETLReport ou ETLItemResult"):
        print_etl_report(value)
    assert capsys.readouterr().out == ""
    assert "report deve ser ETLReport ou ETLItemResult" in caplog.text
