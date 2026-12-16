"""Extração de CDRs delimitados ou de largura fixa para Parquet intermediário.

Este módulo lê arquivos com Spark, seleciona colunas ou recorta campos de
largura fixa conforme um contrato ``CDRTextSchema`` e persiste o resultado em
Parquet pelo método ``extract``; ``extract_dataframe`` retorna o plano
sem essa escrita. O catálogo de layouts é definido em
``teleutils.core.extractors.schemas.text``. A extração atribui nomes aos campos,
adiciona metadados e aplica o filtro do contrato, sem normalizar números
telefônicos ou converter datas e horas para o schema final de destino.

Principais responsabilidades:
    - Consumir contratos de mapeamento por formato via ``CDRTextSchema``.
    - Ler via CSV ou pelo leitor de linhas de texto, conforme ``read_as_text``.
    - Validar o maior índice de coluna apenas na seleção de campos delimitados.
    - Recortar campos de largura fixa, retirar preenchimento final e espaços.
    - Uniformizar nomes de colunas e adicionar metadados de origem.
    - Aplicar filtros de registros definidos pelo contrato de entrada.
    - Persistir o DataFrame intermediário em Parquet e retornar seu caminho.

Dependências relevantes:
    - SparkSession e funções SQL do PySpark para leitura e transformação.
    - CDRTextSchema e TEXT_DEFAULT_SCHEMAS para os contratos de extração.
    - log_operation para registrar início, sucesso e falhas, relançando erros.

Notes:
    Sem ``column_sizes``, os índices de ``column_indices`` são posições de
    coluna baseadas em zero (Python-style indexing). Com ``column_sizes``, são posições de caracteres
    repassadas diretamente a ``substring``, cuja primeira posição é 1 (Spark-style indexing).

    A escrita do resultado usa modo ``overwrite``. O diretório de destino é
    portanto sobrescrito a cada execução de ``extract``. As transformações são
    avaliadas pelo Spark durante a ação de gravação; o retorno não é um DataFrame.

Example:
    >>> extrator = CDRTextExtractor(spark)
    >>> destino = extrator.extract(
    ...     source_folder="dados",
    ...     source_file="ngn_huawei.csv",
    ...     target_file="saida/ngn_huawei",
    ...     cdr_schema="stfc_huawei_ngn",
    ...     operator="prestadora",
    ...     service="stfc",
    ...     cdr_type="stfc"
    ... )
"""

from __future__ import annotations

import logging

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from teleutils._logging import log_operation
from teleutils.core.extractors._extractors_utils import (
    SOURCE_PATH_COLUMN,
    add_source_metadata,
    is_missing_spark_path,
    spark_error_condition,
    validate_metadata_arguments,
)
from teleutils.core.extractors.schemas import (
    TEXT_DEFAULT_SCHEMAS,
    CDRTextSchema,
    resolve_cdr_schema,
)

logger = logging.getLogger(__name__)


class CDRTextExtractor:
    """Orquestra a extração de CDR texto/CSV para um formato intermediário.

    ``extract`` resolve a chave do contrato em ``schemas`` e executa a leitura,
    seleção ou recorte, enriquecimento, filtragem e persistência.

    A separação entre a execução e os mapeamentos em ``schemas`` permite alterar
    configurações de layout sem duplicar o processamento Spark.

    Attributes:
        spark: Sessão Spark utilizada para leitura e escrita de dados.
        schemas: Dicionário de contratos de mapeamento indexados por chave de
            fornecedor ou layout.

    Notes:
        Quando nenhum dicionário é fornecido ao construtor, ``schemas`` referencia
        o catálogo compartilhado ``TEXT_DEFAULT_SCHEMAS``, sem cópia. Alterações
        nesse dicionário são visíveis às instâncias que compartilham a referência.

        Novos contratos podem ser utilizados por ``extract`` através de suas
        chaves em ``schemas``, sem exigir um método específico de layout.
    """

    def __init__(
        self,
        spark: SparkSession,
        schemas: dict[str, CDRTextSchema] = TEXT_DEFAULT_SCHEMAS,
        *,
        show_traceback: bool = False,
    ) -> None:
        """Inicializa o extrator com uma sessão Spark ativa.

        Args:
            spark: Sessão Spark a ser reutilizada nas operações de extração.
            schemas: Dicionário opcional de contratos por layout. Quando omitido,
                a instância usa ``TEXT_DEFAULT_SCHEMAS``.
            show_traceback: Registra a mensagem completa e o traceback em falhas
                das operações de extração. O padrão é ``False``.

        Notes:
            A sessão Spark é mantida em ``self.spark`` e o valor de ``schemas`` é
            mantido em ``self.schemas``. Nenhum arquivo é lido ou escrito durante
            a inicialização.
        """
        self.spark = spark
        self.schemas = schemas
        self.show_traceback = show_traceback

    @log_operation(none_is_incomplete=True)
    def extract(
        self,
        source_folder: str,
        source_file: str,
        target_file: str,
        cdr_schema: str,
        *,
        operator: str | None = "",
        service: str | None = "",
        cdr_type: str | None = "",
    ) -> str | None:
        """Extrai campos e metadados de um layout CDR e grava Parquet intermediário.

        Fluxo de processamento:
            1. Resolve ``cdr_schema`` no catálogo da instância.
            2. Lê linhas de texto ou CSV com as opções do contrato.
            3. Recorta campos de largura fixa ou valida e seleciona colunas por
               posição, atribuindo os nomes de ``column_names``.
            4. Adiciona ``esquema``, ``prestadora``, ``servico``, ``tipo_cdr`` e
               ``arquivo_origem`` para identificar o contrato e a origem.
            5. Mantém registros que atendem ao filtro opcional ``lines_to_keep``.
            6. Grava o resultado em Parquet com modo ``overwrite``.

        Args:
            source_folder: Pasta obrigatória de origem, em caminho Spark/Hadoop.
            source_file: Nome ou glob de arquivos na pasta, como ``*.gz``.
            target_file: Diretório de saída em formato Parquet, sobrescrito
                durante a gravação.
            cdr_schema: Chave do contrato de mapeamento aplicável ao formato de origem.
                Define as opções de leitura, as posições selecionadas, os nomes
                de saída e o filtro opcional.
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
            TypeError: Se algum argumento de entrada tiver tipo inválido.
            ValueError: Se a origem, o contrato, as colunas requeridas ou
                os metadados forem inválidos, conforme ``extract_dataframe``.

        Notes:
            A leitura, a seleção ou o recorte, os metadados e o filtro são
            executados por ``extract_dataframe``; este método acrescenta a
            escrita em modo ``overwrite`` e o retorno do caminho de saída.

            Cada chamada deve receber dados de uma única prestadora e de um
            único tipo de CDR de entrada, mesmo quando ``source_file`` seleciona
            vários arquivos. Essa premissa é responsabilidade do chamador;
            não há validação de homogeneidade entre os arquivos. A classificação
            por registro de ``_tipo_cdr``, quando presente, pode variar, como
            nos registros ``aTSRecord`` e ``iBCFRecord``.

            Não há lista fechada de prestadoras, serviços ou tipos de CDR.
            Novos contratos podem ser adicionados a ``self.schemas`` em tempo
            de execução e selecionados por ``cdr_schema``. A validação dos
            valores e da consistência dos dados após a extração cabe ao usuário.
            Informações incorretas ou localização inadequada dos arquivos podem
            produzir metadados e dados inconsistentes.

            Na leitura CSV, ``inferSchema=False`` desativa a inferência de tipos,
            ``schema.schema`` é repassado ao leitor e espaços iniciais e finais
            são ignorados. No ramo ``read_as_text``, cada linha vira uma coluna
            ``value``; delimitador, cabeçalho e schema Spark não são aplicados.
            A origem de cada linha é mantida em uma coluna interna, removida
            antes da persistência.

            ``read_as_text=True`` seleciona o leitor Spark
            ``text``, sem criar RDDs no código Python. Ambos os leitores
            carregam a pasta e aplicam ``source_file`` como ``pathGlobFilter``.

            Com ``column_sizes``, os campos são recortados da coluna ``value``
            por ``substring``. Os índices seguem a convenção dessa função
            (primeiro caractere na posição 1), sem ajuste ou validação de largura.
            A coluna ``value`` vem de ``read_as_text=True`` ou de um schema CSV que a
            defina (por exemplo, ``schema="value string"``). Uma coluna
            ``value`` ausente impede o recorte.
            Se ``fill_char`` não estiver vazio, o padrão ``fill_char + '+$'``
            remove o preenchimento final; seu conteúdo é usado como expressão
            regular, sem escape. Em seguida, ``trim`` remove espaços das bordas.

            Sem ``column_sizes``, a seleção usa posições de coluna baseadas em
            zero, não nomes de origem, para suportar cabeçalhos não confiáveis.
            Apenas os campos selecionados ou recortados seguem para a saída,
            junto dos metadados. Não há conversão adicional de tipos dos campos.

            ``_tipo_cdr``, quando mapeada, prevalece sobre o argumento ou a
            inferência de ``tipo_cdr``, inclusive quando nula. Um log informa
            essa precedência. A coluna é removida somente depois dos filtros.

            ``esquema`` recebe a chave ``cdr_schema``. ``prestadora``, ``servico``
            e ``tipo_cdr`` usam argumentos prioritários sobre os diretórios
            ``../operator/service/cdr_type`` do arquivo efetivamente lido.
            Somente campos ausentes são inferidos e verificados por uma ação
            Spark antes da escrita. Argumentos completos dispensam a validação
            da hierarquia. ``arquivo_origem`` é o nome do arquivo, decodificado
            como URI e preservando sinais de mais literais; se o contrato
            mapear uma coluna ``arquivo_origem``, seus valores são mantidos e
            apenas os nulos são preenchidos com o nome do arquivo inferido do
            caminho. Nenhum contrato do catálogo padrão a mapeia. No leitor de
            texto, a origem é preservada pelo caminho completo em
            ``_metadata.file_path``. No leitor CSV, o mesmo vale, exceto quando
            o arquivo contém uma coluna física ``_metadata``: nesse caso usa
            ``input_file_name()``, indisponível no Unity Catalog, portanto essa
            estrutura não é compatível nesse ambiente.

            O filtro é aplicado depois da seleção, renomeação e adição dos
            metadados; por isso, seu primeiro elemento deve corresponder a um
            nome presente em ``schema.column_names`` (exigência validada por
            ``CDRTextSchema``). Os valores especiais ``"is not null"`` e
            ``"is null"`` testam nulidade. Qualquer outro valor exige igualdade
            com um literal e não mantém nulos na coluna filtrada.

            Se uma entrada não for encontrada na leitura inicial (caminho
            ausente ou nenhum arquivo correspondente a ``source_file``), um
            aviso é registrado e ``None`` é retornado sem escrita. As demais
            exceções são registradas e relançadas; falhas podem ocorrer
            posteriormente durante a execução lazy do Spark.

        """

        df = self.extract_dataframe(
            source_folder,
            source_file,
            cdr_schema,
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
        source_folder: str,
        source_file: str,
        cdr_schema: str,
        *,
        operator: str | None = "",
        service: str | None = "",
        cdr_type: str | None = "",
    ) -> DataFrame | None:
        """Constrói a extração sem gravar Parquet intermediário.

        Args:
            source_folder: Pasta obrigatória de origem, em caminho Spark/Hadoop.
            source_file: Nome ou glob de arquivos na pasta, como ``*.gz``.
                Não aceita caminho nem lista de caminhos.
            cdr_schema: Chave do contrato de extração.
            operator: Prestadora explícita ou inferida do caminho.
            service: Serviço explícito ou inferido do caminho.
            cdr_type: Tipo explícito ou inferido; ``_tipo_cdr`` prevalece.

        Returns:
            DataFrame associado a ``self.spark`` ou ``None`` se a entrada não
            for encontrada na leitura inicial. Para consumo direto por um
            transformador, construa este extrator com ``transformer.spark``.

        Raises:
            TypeError: Se os argumentos de origem ou de schema não forem strings,
                ou se os metadados não forem strings nem ``None``.
            ValueError: Se pasta ou nome forem vazios ou inválidos, o schema não
                existir, uma coluna requerida estiver ausente ou os metadados
                forem inválidos ou não puderem ser inferidos.

        Notes:
            Preserva as validações de ``extract``, inclusive a ação Spark
            para verificar metadados inferidos. O retorno não comprova que
            todo o dataset foi processado; falhas podem surgir na ação final.
        """
        for name, value in (
            ("source_folder", source_folder),
            ("source_file", source_file),
        ):
            if not isinstance(value, str):
                raise TypeError(f"{name} deve ser uma string.")
            if not value.strip() or any(
                ord(char) < 32 or ord(char) == 127 for char in value
            ):
                raise ValueError(
                    f"{name} não pode ser vazio nem conter caracteres de controle."
                )
        if "/" in source_file or "\\" in source_file or source_file in (".", ".."):
            raise ValueError(
                "source_file deve ser um nome ou glob de arquivos, sem caminho."
            )

        schema = resolve_cdr_schema(self.schemas, cdr_schema)
        validate_metadata_arguments(operator, service, cdr_type)

        source_path = f"{source_folder.rstrip('/')}/{source_file}"
        if schema.read_as_text:
            logger.info("Lendo arquivo(s) de texto: %r", source_path)
        else:
            logger.info(
                "Lendo arquivo(s) CSV: %r com delimitador '%s' e header=%s",
                source_path,
                schema.delimiter,
                schema.has_header,
            )

        reader = self.spark.read.option("pathGlobFilter", source_file)
        try:
            if schema.read_as_text:
                df = reader.text(source_folder).select(
                    F.col("_metadata.file_path").alias(SOURCE_PATH_COLUMN),
                    F.col("value"),
                )
            else:
                df = reader.csv(
                    source_folder,
                    sep=schema.delimiter,
                    header=schema.has_header,
                    schema=schema.schema,
                    inferSchema=False,
                    ignoreLeadingWhiteSpace=True,
                    ignoreTrailingWhiteSpace=True,
                )
                # Uma coluna física "_metadata" oculta a coluna virtual do Spark.
                source_path = (
                    F.input_file_name()
                    if "_metadata" in df.columns
                    else F.col("_metadata.file_path")
                )
                df = df.withColumn(SOURCE_PATH_COLUMN, source_path)
        except AnalysisException as error:
            if is_missing_spark_path(error):
                logger.warning("Entrada não encontrada em %r: %s", source_path, error)
                return None
            # Sem um schema explícito, o CSV falha antes de expor inputFiles().
            if (
                schema.read_as_text
                or spark_error_condition(error) != "UNABLE_TO_INFER_SCHEMA"
                or reader.text(source_folder).inputFiles()
            ):
                raise
            logger.warning("Nenhum arquivo de entrada encontrado em %r.", source_path)
            return None
        if not df.inputFiles():
            logger.warning("Nenhum arquivo de entrada encontrado em %r.", source_path)
            return None

        if schema.column_sizes:
            if "value" not in df.columns:
                raise ValueError(
                    f"Schema '{schema.name}' requer a coluna 'value' para "
                    f"recortar campos de largura fixa: {source_path!r}."
                )
            columns_expressions = []
            for indice, size, name in zip(
                schema.column_indices, schema.column_sizes, schema.column_names
            ):
                col_expression = F.substring(F.col("value"), indice, size)
                if schema.fill_char:
                    # fill_char entra no padrão sem escape de metacaracteres.
                    fill_pattern = f"{schema.fill_char}+$"
                    col_expression = F.regexp_replace(col_expression, fill_pattern, "")
                col_expression = F.trim(col_expression)
                columns_expressions.append(col_expression.alias(name))
            df = df.select(*columns_expressions, F.col(SOURCE_PATH_COLUMN))
        else:
            # Valida se todos os índices solicitados existem no DataFrame lido.
            logger.info("Validando índices de coluna para o esquema '%s'", schema.name)
            max_index = max(schema.column_indices)
            source_columns = [name for name in df.columns if name != SOURCE_PATH_COLUMN]
            if max_index >= len(source_columns):
                raise ValueError(
                    f"Schema '{schema.name}' requer coluna no índice {max_index}, "
                    f"mas o arquivo possui apenas {len(source_columns)} colunas.\n"
                    f"Verifique se o delimitador '{schema.delimiter}' está correto "
                    f"para o arquivo: {source_path!r}\n"
                    f"Índices solicitados: {schema.column_indices}\n"
                    f"Colunas disponíveis: {list(enumerate(source_columns))}\n"
                    f"Configuração do schema: {schema!r}"
                )

            logger.info(
                "Selecionando e renomeando colunas conforme o esquema '%s'", schema.name
            )
            # A seleção por índice preserva compatibilidade com layouts sem cabeçalho
            # estável, onde nomes de coluna originais não são confiáveis.
            columns_to_keep = [
                F.col(source_columns[index]).alias(column_name)
                for index, column_name in zip(
                    schema.column_indices,
                    schema.column_names,
                )
            ]
            df = df.select(*columns_to_keep, F.col(SOURCE_PATH_COLUMN))

        df = add_source_metadata(
            df,
            cdr_schema,
            operator=operator,
            service=service,
            cdr_type=cdr_type,
            logger=logger,
        )

        if schema.lines_to_keep is not None:
            col_name, col_value = schema.lines_to_keep
            if col_value == "is not null":
                filter_expression = F.col(col_name).isNotNull()
            elif col_value == "is null":
                filter_expression = F.col(col_name).isNull()
            else:
                filter_expression = F.col(col_name) == F.lit(col_value)
            logger.info(
                "Aplicando filtro: %s = '%s' para o esquema '%s'",
                col_name,
                col_value,
                schema.name,
            )
            df = df.filter(filter_expression)

        df = df.drop("_tipo_cdr")
        return df
