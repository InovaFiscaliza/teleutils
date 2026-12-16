# Histórico de versões

Alterações relevantes do `teleutils`, da versão mais recente para a mais antiga.

## 0.3.0

Esta versão reorganiza o pipeline de CDRs e **não é compatível** com o código
escrito para a `0.2.0`. A extração e a transformação passaram a ser dirigidas
por catálogos de layouts. Foram removidos o pacote `robocalls` e a carga em
Iceberg.

### Alterações incompatíveis

| Removido na 0.3.0 | Substituto |
| :-- | :-- |
| `teleutils.core.extractors.CDRTeleparserExtractor` | `CDRParquetExtractor`, com `extract` e `extract_dataframe` e o layout em `cdr_schema`. |
| `CDRTextExtractor.extract_cdr(source_file, target_file, schema)` e os métodos `extract_cdr_<layout>` | `CDRTextExtractor.extract(source_folder, source_file, target_file, cdr_schema)` e `extract_dataframe`. |
| `teleutils.core.extractors.schemas.CDRTeleparserSchema` | `CDRParquetSchema` e `CDRTextSchema`, com os catálogos `PARQUET_DEFAULT_SCHEMAS` e `TEXT_DEFAULT_SCHEMAS` e a função `resolve_cdr_schema`. |
| `teleutils.core.transformers.CDRTeleparserTransformer` e `CDRTextTransformer` | `CDRTransformer`, com um método `transform_<layout>` por chave do catálogo. |
| `teleutils.preprocessing.normalize_number` e `normalize_number_pair` | `extract_number`, que retorna `ExtractionResult(number, success)`. |
| `teleutils.preprocessing.spark_normalize_number` | Nenhum substituto público. A normalização em Spark é aplicada internamente pelo `CDRTransformer`. |
| `teleutils.preprocessing.validar_cnpj` | `is_valid_cnpj`, que também aceita CNPJ alfanumérico. |
| `teleutils.preprocessing.spark_validar_cnpj` | Nenhum substituto público. |
| `teleutils.robocalls` (`RoboCallsExtractor`, `RoboCallsTransformer`, `RoboCallsAnalyzer`) | Nenhum. O pacote foi removido. |

O Parquet final passou a seguir o contrato `TARGET_SCHEMA`, com 39 colunas.
Os nomes e tipos das colunas estão no
[modelo de dados](docs/teleutils_modelo_de_dados.md).

O pacote `teleutils.core.loaders` (`TrinoLoader.upsert_iceberg`), criado
durante o desenvolvimento desta versão, também foi removido antes da
publicação. A `0.3.0` não oferece carga em Iceberg.

### Novidades

- `teleutils.core.orchestrators`: execução em lote de extração e
  transformação a partir de configurações (`run_etl`, `run_etl_item`,
  `load_etl_configs`, `build_config_paths`, `list_databricks_files`), com
  resultados por item (`ETLReport`, `ETLItemResult`, `print_etl_report`).
- Modo direto (`materialize_intermediate=False`), que dispensa o Parquet
  intermediário.
- Suporte a caminhos locais e a volumes do Databricks (Unity Catalog).
- Opção `show_traceback` para registrar mensagens completas de erro.
- Scripts Bash `scripts/copy_cdr_to_local.sh` e `scripts/copy_from_databricks.sh`.

### Correções

- `run_etl` e `run_etl_item` com `base_folder` e `week_dir` deixaram de aceitar
  `output_file_prefix` ausente, `None`, vazio ou inválido. Antes, esses valores
  eram compostos com a semana (por exemplo, `"2026-w01_None"`) e gravavam
  saídas com esse nome. Agora o item resulta em `validation_error`.

Os detalhes de cada interface estão na [referência da API](docs/teleutils_api.md).
