"""Módulo de extração e padronização inicial de CDRs do Teleparser.

Este módulo consolida a lógica de extração de CDRs em parquet para diferentes
fornecedores e layouts produzidos pelo Teleparser. O processo aplica mapeamento
de colunas para um schema intermediário comum, enriquece metadados de origem e
persiste o resultado para a etapa de transformação com ``extract``.
``extract_dataframe`` oferece o mesmo processamento sem escrita intermediária.

As definições de schema (dataclass ``CDRParquetSchema`` e os contratos
padrão por fornecedor) residem no módulo ``teleutils.core.extractors.schemas``,
mantendo aqui apenas a lógica de execução da extração.

Responsabilidades principais:
    - Ler um ou mais caminhos parquet de entrada e projetar colunas
            padronizadas conforme um schema informado.
    - Adicionar metadados de proveniência (``esquema``, ``prestadora``,
      ``servico``, ``tipo_cdr`` e ``arquivo_origem``).
    - Escrever parquet intermediário para consumo pelos transformadores.

Principais funcionalidades:
        - Mapeamento dos layouts SMP Ericsson GSM, Nokia GSM, Huawei VoLTE TIM,
            Ericsson VoLTE Vivo, STFC Italtel NGN TIM e STFC Sigma Claro
            definidos no catálogo padrão (``PARQUET_DEFAULT_SCHEMAS``).
        - Leitura com união de schemas e preenchimento de campos ausentes com nulos.
        - Ignora arquivos Parquet corrompidos na leitura (``ignoreCorruptFiles``).
        - Tratamento literal de nomes de colunas que contêm pontos.
        - Remoção opcional de duplicatas antes do ajuste final de ``tipo_cdr``.

Dependências relevantes:
    - pyspark.sql (DataFrame, SparkSession e funções colunares)
    - teleutils.core.extractors.schemas (contratos de mapeamento por fornecedor)
    - teleutils._logging.log_operation

Notes:
    ``extract`` recebe uma chave de ``PARQUET_DEFAULT_SCHEMAS`` ou do catálogo
    fornecido ao construtor. A seleção renomeia campos sem normalizar números
    telefônicos nem interpretar datas. Colunas existentes preservam seus tipos,
    exceto quando o contrato define ``fill_char``: nesse caso a coluna passa
    por ``regexp_replace`` e o resultado é string. Campos ausentes no
    DataFrame lido são criados como nulos do tipo string.

    As transformações constroem o plano distribuído, materializado pela escrita
    Parquet em modo ``overwrite``. O destino é sobrescrito, sem particionamento
    explícito. O retorno é o caminho de saída, não um DataFrame.

Example:
    >>> extractor = CDRParquetExtractor(spark)
    >>> destino = extractor.extract(
    ...     "/tmp/origem", "/tmp/destino", cdr_schema="smp_ericsson_gsm",
    ...     operator="prestadora", service="smp", cdr_type="gsm"
    ... )
"""

from __future__ import annotations

import logging

from pyspark.errors import AnalysisException  # type: ignore
from pyspark.sql import DataFrame, SparkSession  # type: ignore
from pyspark.sql import functions as F  # type: ignore

from teleutils._logging import format_source_file_for_log, log_operation
from teleutils.core.extractors._extractors_utils import (
    SOURCE_PATH_COLUMN,
    add_source_metadata,
    is_missing_spark_path,
    validate_metadata_arguments,
)
from teleutils.core.extractors.schemas import (
    PARQUET_DEFAULT_SCHEMAS,
    CDRParquetSchema,
    resolve_cdr_schema,
)

PARQUET_EXTRACTOR_LOGGERS_TO_SUPPRESS = (
    "org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat",
    "org.apache.spark.sql.execution.datasources.FileScanRDD",
)

logger = logging.getLogger(__name__)


class CDRParquetExtractor:
    """Executa extração de CDR parquet com mapeamento por fornecedor.

    A classe centraliza a leitura de dados do Teleparser, aplica projeção de
    colunas de acordo com um schema declarado e grava uma saída intermediária
    padronizada para o pipeline de transformação.

    Attributes:
        spark:
            Sessão Spark utilizada para leitura, projeção e escrita dos dados.
        schemas:
            Dicionário de contratos ``CDRParquetSchema`` disponíveis para
            extração, indexados por chave de fornecedor/layout.

    Notes:
        - Os schemas são injetados via construtor (``schemas``), permitindo
            substituir ou estender os contratos padrão sem alterar esta classe.
        - Quando o catálogo é omitido, ``schemas`` referencia o dicionário
            compartilhado ``PARQUET_DEFAULT_SCHEMAS``, sem cópia. Alterações nesse
            dicionário são visíveis às instâncias que compartilham a referência.
        - O fluxo principal está em ``extract``; novos contratos são consumidos
            por sua chave, sem necessidade de um método específico por layout.
    """

    def __init__(
        self,
        spark: SparkSession,
        schemas: dict[str, CDRParquetSchema] = PARQUET_DEFAULT_SCHEMAS,
        *,
        show_traceback: bool = False,
    ) -> None:
        """Inicializa o extrator com sessão Spark ativa e schemas de mapeamento.

        Args:
            spark: Sessão Spark compartilhada pelo pipeline de extração.
            schemas: Dicionário de contratos ``CDRParquetSchema`` a utilizar.
                Quando omitido, os contratos padrão definidos em
                ``PARQUET_DEFAULT_SCHEMAS`` são adotados.
            show_traceback: Registra a mensagem completa e o traceback em falhas
                das operações de extração. O padrão é ``False``.

        Notes:
            A sessão e o dicionário recebidos são armazenados diretamente,
            sem criar uma nova sessão nem copiar o catálogo. Não há leitura
            ou gravação de arquivos durante a inicialização.
        """
        self.spark = spark
        self.schemas = schemas
        self.show_traceback = show_traceback

    @log_operation(none_is_incomplete=True)
    def extract(
        self,
        source_file: str | list[str],
        target_file: str,
        cdr_schema: str,
        unique: bool = False,
        *,
        operator: str | None = "",
        service: str | None = "",
        cdr_type: str | None = "",
    ) -> str | None:
        """Seleciona campos e metadados conforme a chave de um contrato Parquet.

        Fluxo de processamento:
            1. Resolve ``cdr_schema`` no catálogo da instância.
            2. Lê um caminho ou uma lista de caminhos com ``mergeSchema=true``
               e ``ignoreCorruptFiles=true``.
            3. Seleciona e renomeia os campos mapeados, usando nulos do tipo
               string para aqueles ausentes no DataFrame lido. Se o contrato
               define ``fill_char``, remove o seu preenchimento final de cada
               campo mapeado.
            4. Adiciona a chave do contrato e os metadados do arquivo de entrada.
            5. Remove duplicatas, se ``unique`` estiver habilitado.
            6. Remove a coluna intermediária ``_tipo_cdr``, se existir.
            7. Sobrescreve o destino com o Parquet intermediário.

        Args:
            source_file: Caminho do parquet de entrada ou lista não vazia de
                caminhos, expandida na chamada de leitura Spark.
            target_file: Caminho do parquet de saída intermediária.
            cdr_schema: Chave de ``self.schemas`` que identifica o contrato
                ``CDRParquetSchema`` e seus pares ``(origem, destino)``.
            unique: Se verdadeiro, aplica ``dropDuplicates`` considerando todas
                as colunas projetadas e os metadados, antes de remover
                ``_tipo_cdr``. O padrão é ``False``.
            operator: Valor de ``prestadora``. Se vazio ou ``None``, utiliza
                o diretório operator de ``../operator/service/cdr_type/arquivo``.
            service: Valor de ``servico``. Se vazio ou ``None``, utiliza o
                diretório service da mesma estrutura.
            cdr_type: Valor de ``tipo_cdr``. Se vazio ou ``None``, utiliza o
                diretório cdr_type. A coluna ``_tipo_cdr`` prevalece, se existir.

        Returns:
            str | None: Caminho persistido ou ``None`` se a entrada não for
                encontrada na leitura inicial.

        Raises:
            TypeError: Se ``cdr_schema`` não for uma string ou um argumento
                de metadados não for uma string nem ``None``.
            ValueError: Se a lista de caminhos for vazia; o schema não estiver
                no catálogo; um argumento contiver somente espaços; ou algum
                metadado obrigatório não puder ser inferido do caminho.

        Notes:
            A leitura, a projeção, os metadados, a deduplicação e as validações
            são executados por ``extract_dataframe``; este método acrescenta a
            escrita em modo ``overwrite`` e o retorno do caminho de saída.

            Cada chamada deve receber dados de uma única prestadora e de um
            único tipo de CDR de entrada, mesmo quando ``source_file`` contém
            vários caminhos. Essa premissa é responsabilidade do chamador;
            não há validação de homogeneidade entre os arquivos. A classificação
            por registro de ``_tipo_cdr``, quando presente, pode variar, como
            nos registros ``aTSRecord`` e ``iBCFRecord``.

            Não há lista fechada de prestadoras, serviços ou tipos de CDR.
            Novos contratos podem ser adicionados a ``self.schemas`` em tempo
            de execução e selecionados por ``cdr_schema``. A validação dos
            valores e da consistência dos dados após a extração cabe ao usuário.
            Informações incorretas ou localização inadequada dos arquivos podem
            produzir metadados e dados inconsistentes.

            ``mergeSchema=true`` solicita a união dos schemas dos arquivos.
            A ausência de uma coluna é verificada no DataFrame resultante,
            não separadamente em cada arquivo. Ausências são registradas em
            nível de aviso; não interrompem a extração. Não há conversão
            explícita dos tipos das colunas existentes neste método.

            ``ignoreCorruptFiles=true`` faz o Spark ignorar arquivos Parquet
            ilegíveis na leitura, sem interromper a extração; este método não
            registra quais arquivos foram ignorados. Durante a execução, o
            decorator ``suppress_spark_loggers`` reduz temporariamente o nível
            dos loggers ``PARQUET_EXTRACTOR_LOGGERS_TO_SUPPRESS`` para ``ERROR``
            e restaura a configuração anterior ao final, mesmo em caso de falha.

            Se o contrato define ``fill_char``, o conteúdo é usado sem escape
            no padrão ``fill_char + "+$"`` de ``regexp_replace``, removendo as
            repetições finais em todas as colunas mapeadas.

            A projeção preserva a ordem de ``column_mapping`` e descarta campos
            não mapeados. Nomes de origem com pontos são envolvidos em crases:
            o acesso é a uma coluna literal de nível superior, não a um campo
            aninhado. ``job_description`` não é utilizado nesta execução.

            ``esquema`` recebe a chave ``cdr_schema``. ``prestadora``, ``servico``
            e ``tipo_cdr`` usam argumentos prioritários sobre os diretórios
            ``../operator/service/cdr_type`` do arquivo efetivamente lido.
            Somente campos ausentes são inferidos e verificados por uma ação
            Spark antes da escrita. Argumentos completos dispensam a validação
            da hierarquia. ``arquivo_origem`` é o nome do arquivo, decodificado
            como URI e preservando sinais de mais literais, apenas quando o
            contrato não mapeia uma coluna ``arquivo_origem``; se mapeada
            (``smp_ericsson_volte_vivo`` e ``stfc_sigma_claro``), a coluna do
            contrato é mantida, inclusive quando nula. ``esquema``,
            ``prestadora``, ``servico`` e ``tipo_cdr`` substituem colunas de
            mesmo nome na projeção.

            O caminho de origem vem de ``_metadata.file_path``. Se o Parquet
            contém uma coluna física ``_metadata``, usa ``input_file_name()``
            para evitar a colisão; essa função não está disponível no Unity
            Catalog, portanto essa estrutura não é compatível nesse ambiente.

            Se o contrato produzir ``_tipo_cdr``, essa coluna substitui
            ``tipo_cdr`` antes da deduplicação, inclusive quando seu valor é nulo.
            Um log informa que o argumento ou a inferência do tipo foi ignorado.
            Não há fallback para o tipo derivado do diretório. A deduplicação
            inclui ``arquivo_origem`` e ``_tipo_cdr`` quando presente; não há
            nova deduplicação após remover a coluna intermediária.

            A escrita em modo ``overwrite`` materializa o plano Spark e
            sobrescreve o destino antes do retorno. Se uma entrada não for
            encontrada na leitura inicial, registra um aviso e retorna ``None``
            sem escrita. Outras exceções são registradas e relançadas.
        """

        df = self.extract_dataframe(
            source_file,
            cdr_schema,
            unique,
            operator=operator,
            service=service,
            cdr_type=cdr_type,
        )
        if df is None:
            return None
        logger.info("Escrevendo DataFrame extraído para parquet: %s", target_file)
        df.write.mode("overwrite").parquet(target_file)
        return target_file

    @log_operation(none_is_incomplete=True)
    def extract_dataframe(
        self,
        source_file: str | list[str],
        cdr_schema: str,
        unique: bool = False,
        *,
        operator: str | None = "",
        service: str | None = "",
        cdr_type: str | None = "",
    ) -> DataFrame | None:
        """Constrói a extração Parquet sem persistir um intermediário.

        Args:
            source_file: Caminho Parquet ou lista não vazia de caminhos.
            cdr_schema: Chave do contrato de extração.
            unique: Remove duplicatas antes de descartar ``_tipo_cdr``.
            operator: Prestadora explícita ou inferida do caminho.
            service: Serviço explícito ou inferido do caminho.
            cdr_type: Tipo explícito ou inferido; ``_tipo_cdr`` prevalece.

        Returns:
            DataFrame associado a ``self.spark`` ou ``None`` se a entrada não
            for encontrada na leitura inicial. Para consumo direto por um
            transformador, construa o extrator com ``transformer.spark``.

        Notes:
            Preserva as validações e opções de leitura de ``extract``.
            Metadados inferidos podem executar uma ação antecipada. Avisos
            Spark da execução adiada não são suprimidos por este método;
            somente ``extract`` envolve sua escrita nessa supressão.
        """
        if isinstance(source_file, list) and not source_file:
            raise ValueError("source_file deve conter ao menos um caminho de entrada.")
        schema = resolve_cdr_schema(self.schemas, cdr_schema)
        validate_metadata_arguments(operator, service, cdr_type)

        source_file_log = format_source_file_for_log(source_file)
        logger.info("Lendo arquivo(s) parquet: %s", source_file_log)

        reader = self.spark.read.option("mergeSchema", "true").option(
            "ignoreCorruptFiles", "true"
        )
        try:
            if isinstance(source_file, list):
                df = reader.parquet(*source_file)
            else:
                df = reader.parquet(source_file)
        except AnalysisException as error:
            if not is_missing_spark_path(error):
                raise
            logger.warning("Entrada não encontrada em %s: %s", source_file_log, error)
            return None

        if SOURCE_PATH_COLUMN not in df.columns:
            source_path = (
                F.input_file_name()
                if "_metadata" in df.columns
                else F.col("_metadata.file_path")
            )
            df = df.withColumn(SOURCE_PATH_COLUMN, source_path)
        missing_columns = [
            source_col
            for source_col, _ in schema.column_mapping
            if source_col not in df.columns
        ]

        if missing_columns:
            logger.warning(
                "Schema '%s': colunas ausentes no parquet: %s. "
                "Criando-as com valor nulo.",
                schema.name,
                missing_columns,
            )

        # Crases fazem o Spark interpretar pontos no nome de origem literalmente,
        # sem tratá-los como separadores de campos aninhados.
        select_expressions = []
        for source_col, target_col in schema.column_mapping:
            if source_col in df.columns:
                source_expression = (
                    F.col(f"`{source_col}`") if "." in source_col else F.col(source_col)
                )
            else:
                source_expression = F.lit(None).cast("string")

            if schema.fill_char:
                # fill_char entra no padrão sem escape de metacaracteres.
                fill_pattern = f"{schema.fill_char}+$"
                source_expression = F.regexp_replace(
                    source_expression, fill_pattern, ""
                )
            select_expressions.append(source_expression.alias(target_col))

        df = df.select(*select_expressions, F.col(SOURCE_PATH_COLUMN))
        df = add_source_metadata(
            df,
            cdr_schema,
            operator=operator,
            service=service,
            cdr_type=cdr_type,
            logger=logger,
        )

        if unique:
            df = df.dropDuplicates()
            logger.info(
                "Parâmetro unique: %s. Removendo duplicatas.",
                unique,
            )

        if "_tipo_cdr" in df.columns:
            df = df.drop("_tipo_cdr")

        return df
