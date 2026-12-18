"""Enriquecimento compartilhado de metadados dos extratores de CDR.

Funções de apoio usadas por ``CDRTextExtractor`` e ``CDRParquetExtractor``:

* ``is_missing_spark_path`` e ``spark_error_condition``: identificam a
  condição de erro ``PATH_NOT_FOUND`` de uma ``AnalysisException``, usada por
  ``CDRParquetExtractor`` para tratar entrada inexistente.
* ``source_path_expression``: expressão do caminho do arquivo de origem,
  tolerante a uma coluna física ``_metadata`` (caixa conforme a sessão Spark).
* ``validate_metadata_arguments``: validação de ``operator``, ``service`` e
  ``cdr_type``.
* ``add_source_metadata``: adição das colunas ``esquema``, ``prestadora``,
  ``servico``, ``tipo_cdr`` e ``arquivo_origem`` ao DataFrame extraído.

Fluxo de metadados: o extrator garante a coluna interna
``SOURCE_PATH_COLUMN`` (caminho do arquivo de cada registro), mantém-na
na seleção de colunas e, ao final, ``add_source_metadata`` deriva os metadados
a partir dela e a remove do resultado.

Dependências:
    - ``pyspark``: DataFrames, funções SQL e exceções de análise
      (``AnalysisException``).

Notes:
    ``DecoratorMethod``, ``wraps`` e ``cast`` são importados/definidos neste
    módulo, mas não são utilizados por nenhuma função atual.
"""

from __future__ import annotations

import logging
from typing import Any, Callable, TypeVar

from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

DecoratorMethod = TypeVar("DecoratorMethod", bound=Callable[..., Any])


# Coluna interna que carrega o caminho do arquivo de origem de cada registro.
# É criada pela leitura (``_metadata.file_path``; nos extratores Parquet e CSV, com
# ``input_file_name()`` se o arquivo já tiver uma coluna física ``_metadata``,
# em qualquer caixa conforme ``spark.sql.caseSensitive``),
# consumida por ``add_source_metadata`` e removida do resultado final.
SOURCE_PATH_COLUMN = "__teleutils_source_path"


def source_path_expression(df: DataFrame) -> Column:
    """Retorna a expressão do caminho do arquivo de origem.

    Prioriza _metadata.file_path e considera a possibilidade de uma
    coluna física _metadata ocultar os metadados virtuais do Spark.

    Preserva o comportamento original quando spark.sql.caseSensitive
    está disponível.

    Quando a configuração está indisponível, como em determinados
    ambientes Spark Connect, rejeita colisões conhecidas em vez de
    utilizar um fallback potencialmente incompatível com Unity Catalog.

    Args:
        df: DataFrame lido de arquivos.

    Returns:
        Expressão contendo o caminho completo do arquivo de origem.

    Raises:
        RuntimeError: Quando uma colisão conhecida impede recuperar
            os metadados com segurança.
    """
    try:
        case_sensitive = (
            str(df.sparkSession.conf.get("spark.sql.caseSensitive", "false")).lower()
            == "true"
        )

    except Exception as error:
        # Trata exclusivamente a indisponibilidade da configuração.
        # Outras falhas devem continuar sendo propagadas.
        get_condition = getattr(error, "getCondition", None)

        condition = get_condition() if callable(get_condition) else None

        if condition != "CONFIG_NOT_AVAILABLE" and (
            "CONFIG_NOT_AVAILABLE" not in str(error)
        ):
            raise

        # Uma coluna física com esse nome exato oculta os metadados
        # virtuais, independentemente da sensibilidade a maiúsculas.
        if "_metadata" in df.columns:
            raise RuntimeError(
                "Não é possível recuperar o caminho de origem: "
                "coluna física _metadata presente e configuração "
                "spark.sql.caseSensitive indisponível."
            ) from error

        # Sem colisão exata conhecida, utiliza os metadados virtuais.
        # O caso _METADATA ainda exige validação no ambiente real,
        # pois a sensibilidade da sessão não pôde ser consultada.
        return F.col("_metadata.file_path")

    # Mantém o comportamento original no Spark local.
    shadowed = any(
        name == "_metadata" if case_sensitive else name.lower() == "_metadata"
        for name in df.columns
    )

    return F.input_file_name() if shadowed else F.col("_metadata.file_path")


def is_missing_spark_path(error: AnalysisException) -> bool:
    """Identifica a condição estruturada de caminho ausente do Spark.

    Args:
        error: Exceção de análise levantada pela leitura Spark.

    Returns:
        ``True`` se a condição de erro for ``PATH_NOT_FOUND``.
    """
    return spark_error_condition(error) == "PATH_NOT_FOUND"


def spark_error_condition(error: AnalysisException) -> str | None:
    """Obtém a condição de erro no Spark 3.5 ou posterior.

    Usa ``getCondition`` quando disponível e, caso contrário, ``getErrorClass``
    (versões anteriores do PySpark).

    Args:
        error: Exceção de análise do PySpark da qual se extrai a condição.

    Returns:
        Nome da condição de erro. Com ``getCondition``, ``None`` se o valor
            retornado não for uma string; no caminho de ``getErrorClass``, o
            valor retornado por esse método.
    """
    get_condition = getattr(error, "getCondition", None)
    if callable(get_condition):
        condition = get_condition()
        return condition if isinstance(condition, str) else None
    return error.getErrorClass()


def validate_metadata_arguments(
    operator: str | None, service: str | None, cdr_type: str | None
) -> None:
    """Valida tipos e espaços em branco, sem restringir os nomes permitidos.

    ``None`` e strings vazias indicam que o valor não foi informado.
    Strings válidas são preservadas sem normalização.

    Args:
        operator: Prestadora informada pelo chamador, ou ``None``/vazio.
        service: Serviço informado pelo chamador, ou ``None``/vazio.
        cdr_type: Tipo de CDR informado pelo chamador, ou ``None``/vazio.

    Raises:
        TypeError: Se um valor informado não for uma string.
        ValueError: Se um valor contiver somente espaços em branco.
    """
    for name, value in (
        ("operator", operator),
        ("service", service),
        ("cdr_type", cdr_type),
    ):
        if value is None:
            continue
        if not isinstance(value, str):
            raise TypeError(f"{name} deve ser uma string ou None.")
        if value and not value.strip():
            raise ValueError(f"{name} não pode conter somente espaços em branco.")


def add_source_metadata(
    df: DataFrame,
    cdr_schema: str,
    *,
    operator: str | None = "",
    service: str | None = "",
    cdr_type: str | None = "",
    logger: logging.Logger | None = None,
) -> DataFrame:
    """Adiciona cinco metadados com argumentos prioritários sobre diretórios.

    A coluna interna ``SOURCE_PATH_COLUMN`` deve conter o arquivo efetivo de
    cada registro. A estrutura esperada é ``../operator/service/cdr_type/arquivo``.
    Somente campos não informados são inferidos e verificados. Não há validação
    de homogeneidade ou de nomes contra catálogos de valores permitidos.

    ``_tipo_cdr``, quando presente, prevalece inclusive com valores nulos. A
    coluna é preservada para filtros e deduplicação realizados pelo chamador.
    O caminho interno é removido do resultado. Nomes de arquivos e diretórios
    passam por decodificação de URI, preservando sinais de mais literais.

    A verificação de campos inferidos executa uma ação Spark antes da escrita.
    Quando nenhum campo depende do caminho, essa verificação é dispensada.

    Uma coluna ``arquivo_origem`` já existente em ``df`` (mapeada pelo contrato
    do layout) é mantida, e seus valores nulos são preenchidos com o nome do
    arquivo inferido do caminho.

    Args:
        df: DataFrame extraído, com a coluna ``SOURCE_PATH_COLUMN``.
        cdr_schema: Chave do schema, gravada na coluna ``esquema``.
        operator: Valor de ``prestadora``; se vazio, é inferido do quarto
            segmento a partir do fim do caminho.
        service: Valor de ``servico``; se vazio, é inferido do terceiro
            segmento a partir do fim.
        cdr_type: Valor de ``tipo_cdr``; se vazio, é inferido do penúltimo
            segmento do caminho.
        logger: Logger usado ao registrar que ``_tipo_cdr`` prevaleceu; se
            ``None``, usa o logger do módulo.

    Returns:
        DataFrame com as colunas ``esquema``, ``prestadora``, ``servico``,
        ``tipo_cdr`` e ``arquivo_origem``; valores nulos desta última são
        preenchidos com o nome do arquivo extraído do caminho.
        ``SOURCE_PATH_COLUMN`` é removida.

    Raises:
        TypeError: Se um argumento de metadados tiver tipo inválido.
        ValueError: Se faltar o caminho interno, um argumento contiver somente
            espaços ou não for possível inferir algum campo obrigatório.
    """
    validate_metadata_arguments(operator, service, cdr_type)
    if SOURCE_PATH_COLUMN not in df.columns:
        raise ValueError("O DataFrame não contém o caminho dos arquivos de origem.")

    path = F.parse_url(F.col(SOURCE_PATH_COLUMN), F.lit("PATH"))
    segments = F.split(path, "/")
    inferred_names = []
    expressions = {"esquema": F.lit(cdr_schema)}
    for name, value, position in (
        ("prestadora", operator, -4),
        ("servico", service, -3),
        ("tipo_cdr", cdr_type, -2),
    ):
        if name == "tipo_cdr" and "_tipo_cdr" in df.columns:
            expressions[name] = F.col("_tipo_cdr")
            operation_logger = (
                logger if logger is not None else logging.getLogger(__name__)
            )
            operation_logger.info(
                "Coluna _tipo_cdr encontrada nos dados; o argumento cdr_type "
                "ou a inferência pelo caminho foi ignorado."
            )
        elif value:
            expressions[name] = F.lit(value)
        else:
            segment = F.try_element_at(segments, F.lit(position))
            expressions[name] = F.url_decode(F.regexp_replace(segment, r"\+", "%2B"))
            inferred_names.append(name)

    filename = F.try_element_at(segments, F.lit(-1))
    inferred_filename = F.url_decode(F.regexp_replace(filename, r"\+", "%2B"))
    if "arquivo_origem" in df.columns:
        expressions["arquivo_origem"] = F.coalesce(
            F.col("arquivo_origem"), inferred_filename
        )
    else:
        expressions["arquivo_origem"] = inferred_filename
    df = df.withColumns(expressions)

    if inferred_names:
        invalid = F.lit(False)
        for name in inferred_names:
            invalid = invalid | F.col(name).isNull() | (F.trim(F.col(name)) == "")
        failures = (
            df.filter(invalid)
            .select(SOURCE_PATH_COLUMN, *inferred_names)
            .limit(1)
            .collect()
        )
        if failures:
            record = failures[0]
            missing = [
                name
                for name in inferred_names
                if not record[name] or not record[name].strip()
            ]
            raise ValueError(
                f"Não foi possível inferir {missing} do arquivo "
                f"{record[SOURCE_PATH_COLUMN]!r}. "
                "Use a estrutura ../operator/service/cdr_type/arquivo "
                "ou informe os argumentos correspondentes."
            )

    return df.drop(SOURCE_PATH_COLUMN)
