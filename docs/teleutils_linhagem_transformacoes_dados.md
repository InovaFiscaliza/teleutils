# Documentação da Linhagem e Transformação dos Dados

Este documento descreve, coluna a coluna, como os CDRs de origem chegam ao Parquet final padronizado pelo pacote `teleutils`. Ele foi recriado a partir da análise estática do código atual, que é a fonte da verdade. Testes pontuais em PySpark 3.5.5 com amostras sintéticas confirmaram comportamentos do Spark que a leitura do código não resolve. Esses testes estão identificados no texto.

**Escopo:** da leitura dos arquivos de origem pelos extratores até a escrita do Parquet final por [`CDRBaseTransformer._write_parquet`](../src/teleutils/core/transformers/base_transformer.py#L698). Ficam fora do escopo o módulo depreciado `robocalls` e a carga posterior no Trino ([`trino_loader.py`](../src/teleutils/core/loaders/trino_loader.py)).

## 1. Visão geral do fluxo

```text
Arquivos de origem (Parquet do Teleparser, CSV delimitado ou texto de largura fixa)
→ Extração (CDRParquetExtractor ou CDRTextExtractor + catálogo de schemas)
→ Parquet extraído (modo materializado) ou DataFrame extraído (modo direto)
→ Transformações específicas do layout (CDRTransformer.transform_<schema>)
→ DataFrame intermediário com nomes de origem de TARGET_SCHEMA
→ Padronização comum (CDRBaseTransformer._apply_standard_pipeline)
→ Seleção, cast e renomeação (CDRBaseTransformer._select_transformed_columns)
→ Parquet final particionado por no_tipo_chamada (CDRBaseTransformer._write_parquet)
```

| Componente | Arquivo | Responsabilidade na linhagem |
| :-- | :-- | :-- |
| Orquestrador | [`etl.py`](../src/teleutils/core/orchestrators/etl.py), [`config.py`](../src/teleutils/core/orchestrators/config.py) | Valida as configurações, escolhe o extrator pelo catálogo que contém a chave `schema` e resolve `transform_<schema>` com `getattr`. Também define o modo materializado ou direto. Não altera colunas. |
| Catálogo Parquet | [`schemas/parquet.py`](../src/teleutils/core/extractors/schemas/parquet.py) | `PARQUET_DEFAULT_SCHEMAS`: pares `(origem, destino)` por layout e, opcionalmente, `fill_char`. |
| Catálogo texto | [`schemas/text.py`](../src/teleutils/core/extractors/schemas/text.py), [`schemas/_claro.py`](../src/teleutils/core/extractors/schemas/_claro.py) | `TEXT_DEFAULT_SCHEMAS`: leitor, delimitador, índices ou posições, larguras, nomes de saída e filtro. PIT e SS8BF usam `StructType` posicionais. |
| Extrator Parquet | [`parquet_extractors.py`](../src/teleutils/core/extractors/parquet_extractors.py) | Lê, projeta e renomeia as colunas do catálogo, cria nulas as ausentes, remove `fill_char` e acrescenta metadados. |
| Extrator texto | [`text_extractors.py`](../src/teleutils/core/extractors/text_extractors.py) | Seleciona por índice (CSV) ou recorta `value` (largura fixa), filtra registros e acrescenta metadados. |
| Metadados | [`_extractors_utils.py`](../src/teleutils/core/extractors/_extractors_utils.py) | `add_source_metadata` cria `esquema`, `prestadora`, `servico`, `tipo_cdr` e `arquivo_origem`. |
| Transformador base | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py) | Executa o pipeline comum, a projeção final e a escrita. |
| Transformador de layouts | [`transformers.py`](../src/teleutils/core/transformers/transformers.py) | Contém um método `transform_<schema>` por layout e as funções auxiliares de composição, células e datas. |
| Extração de números | [`phone_number_extractor.py`](../src/teleutils/preprocessing/phone_number_extractor.py) | `extract_number`, chamada pela pandas UDF `_extract_numbers`. |
| Configuração | [`_config.py`](../src/teleutils/_config.py) | `TARGET_SCHEMA`, `PRIMARY_KEY_COLUMNS`, `MIN_SAFE_DATE`, `NULL_SENTINEL_VALUE`, `SUBSCRIBER_NUMBER_NULL_SENTINEL_VALUE`, MCC e MNC. |

### 1.1 Caminhos de execução

O orquestrador ([`run_etl`](../src/teleutils/core/orchestrators/etl.py#L628) e `run_etl_item`) oferece dois caminhos. Ambos chamam os mesmos métodos de extração e transformação.

| Aspecto | Materializado (`materialize_intermediate=True`, padrão) | Direto (`materialize_intermediate=False`) |
| :-- | :-- | :-- |
| Extração | `extract`: `extract_dataframe` + `write.mode("overwrite").parquet(extracted_file)`, sem partição | `extract_dataframe`, sem escrita |
| Sessão da extração | Sessão `spark` do chamador | `transformer.spark`, a sessão efetiva do transformador |
| Entrada da transformação | Caminho do Parquet intermediário, lido por `_resolve_input` com `self.spark.read.parquet` | DataFrame. `_resolve_input` exige `source_file.sparkSession is self.spark` |
| Sessão da transformação | Sessão derivada com `spark.sql.timestampType=TIMESTAMP_NTZ` quando a configuração é bem-sucedida; nas exceções tratadas, vale a última sessão atribuída a `self.spark` (veja abaixo) | A mesma |
| Fronteira física | Os tipos passam pelo Parquet intermediário | Não há persistência intermediária; o plano é materializado apenas na escrita final |

Diferenças relevantes, sem presumir equivalência:

- `CDRTransformer(spark)` tenta criar a sessão com `spark.newSession()` e definir `TIMESTAMP_NTZ` nela. A sessão derivada não herda os ajustes de SQL feitos em tempo de execução na sessão do chamador, como `spark.sql.ansi.enabled`. Em `TypeError` ou `PySparkException`, o construtor registra um aviso e mantém a sessão recebida se `newSession()` falhar, ou a derivada se `conf.set` falhar. Nos dois casos, a validação de `TIMESTAMP_NTZ` é dispensada na entrada e na escrita. O parsing e os cálculos temporais usam a sessão efetiva, mas o cast final para `timestamp_ntz` continua explícito em [SEL]. Outras exceções são propagadas.
- Nos logs do ETL, dos extratores e do transformador, `show_traceback=True` habilita a mensagem completa e o traceback Python ao registrar exceções. Já [`print_etl_report`](../src/teleutils/core/orchestrators/etl.py#L161) usa sua própria opção `show_traceback` para escolher entre a primeira linha e a mensagem completa armazenada no resultado, sem armazenar nem imprimir separadamente o traceback Python. `only_errors` omite os detalhes dos itens bem-sucedidos, mas mantém as contagens totais. Essas opções não alteram colunas ou valores.
- Nos dois modos, `add_source_metadata` pode executar um `collect` antecipado para validar metadados inferidos do caminho.
- Os resultados reais dos dois modos não foram comparados por execução.

**Entrada por tipo de extrator.** Em [`_execute_item`](../src/teleutils/core/orchestrators/etl.py#L503), o caminho `ConfigPaths.source_file` é repassado de formas diferentes:

- **Extrator de texto:** o caminho é dividido na última `/` em pasta (`source_folder`) e nome ou glob (`source_file`). O glob é aplicado como `pathGlobFilter` e vale apenas para o último componente.
- **Extrator Parquet:** recebe o caminho completo. O orquestrador não repassa `unique`, que fica com o padrão `False`.

### 1.2 Pontos de entrada e layouts

Cada uma das 17 chaves dos catálogos tem um método `transform_<chave>` em [`CDRTransformer`](../src/teleutils/core/transformers/transformers.py#L434). `transform_stfc_tropico_lega_claro` e `transform_stfc_tropico_legb_claro` são aliases do mesmo método `transform_stfc_tropico_claro`. Os layouts diferem apenas no catálogo de extração. O despachante genérico `CDRTransformer.transform` não é usado pelo orquestrador. Veja a seção [Inconsistências identificadas](#inconsistências-identificadas).

| Catálogo | Chaves |
| :-- | :-- |
| `PARQUET_DEFAULT_SCHEMAS` (6) | `smp_ericsson_gsm`, `smp_nokia_gsm`, `smp_huawei_volte_tim`, `smp_ericsson_volte_vivo`, `stfc_italtel_ngn_tim`, `stfc_sigma_claro` |
| `TEXT_DEFAULT_SCHEMAS` (11) | `stfc_huawei_ngn`, `stfc_huawei_ngn_tim`, `stfc_fcdr_vivo`, `stfc_7n_oi`, `stfc_tropico_oi`, `stfc_axe_claro`, `stfc_pcl_claro`, `stfc_tropico_lega_claro`, `stfc_tropico_legb_claro`, `stfc_pit_claro`, `stfc_ss8bf_claro` |

## 2. Convenções utilizadas

| Nível | Descrição |
| :-- | :-- |
| Colunas Originais | Colunas presentes na origem. Nos layouts Parquet, é o nome da coluna. Nos CSV sem schema, é o índice do campo, de base 0. Nos CSV com `StructType`, é o nome do campo do schema e o índice. Nos layouts de largura fixa, são a posição inicial (base 1, `substring`) e a largura em `value`. |
| Colunas Extraídas | Colunas produzidas pelo extrator, isto é, o destino do catálogo ou um metadado. |
| Coluna Intermediária | Coluna criada ou alterada durante a transformação, antes da projeção final. |
| Coluna Final | Coluna do contrato `TARGET_SCHEMA`, depois de cast e alias. |

`Não aplicável` indica que a etapa não existe. `Mantida sem alteração` indica que a coluna atravessa a etapa sem mudança de conteúdo.

**Classificação das operações:**

- **Transformação:** o conteúdo é calculado, convertido, normalizado, combinado, condicionado ou derivado.
- **Renomeação:** apenas o nome muda. Ocorre na extração (alias do catálogo) e na projeção final (alias para o nome de destino).
- **Cópia:** o valor é transferido sem alteração de conteúdo pelo transformador do layout. Operações da extração, como `trim`, `fill_char` e os efeitos do leitor CSV, estão descritas por fluxo.
- **Valor constante:** a coluna é criada por literal, sem coluna de origem.
- **Sem origem:** a coluna é criada nula por `_fill_missing_columns`. O valor final é `NULL`, o sentinela da chave ou `MIN_SAFE_DATE`.

### 2.1 Legenda das etapas comuns

As tabelas da seção 3 usam os códigos abaixo para não repetir operações que valem para todos os fluxos. Todas as linhas terminam implicitamente em **[SEL]**.

| Código | Função | Operação |
| :-- | :-- | :-- |
| [NUL] | [`_fill_missing_columns`](../src/teleutils/core/transformers/base_transformer.py#L538) | Cria como `F.lit(None)`, sem tipo, cada chave de `TARGET_SCHEMA` ausente no DataFrame. |
| [TS] | [`_format_date_time`](../src/teleutils/core/transformers/base_transformer.py#L306) | `greatest(try_to_timestamp(col, máscara), MIN_SAFE_DATE)`. Nulos, valores inválidos e datas anteriores a `1901-01-01 00:00:00` resultam em `MIN_SAFE_DATE`. |
| [FIM] | `_format_date_time` | `data_hora_fim` não nula recebe [TS] com a máscara de `data_hora`. Nula, recebe `data_hora` normalizada + `make_interval(secs=duracao)`. Um texto não nulo e inválido vira `MIN_SAFE_DATE`, sem usar a duração. |
| [DUR] | `_format_date_time` + [`_cast_as_int`](../src/teleutils/core/transformers/base_transformer.py#L275) | `coalesce(try_cast(duracao as int), 0)`. Nulo, texto não numérico e valor fora do intervalo de inteiro de 32 bits resultam em `0`, inclusive com `spark.sql.ansi.enabled=true`. |
| [UDF] | [`_extract_phone_numbers`](../src/teleutils/core/transformers/base_transformer.py#L431) + [`_extract_numbers`](../src/teleutils/core/transformers/base_transformer.py#L84) + [`extract_number`](../src/teleutils/preprocessing/phone_number_extractor.py#L307) | A pandas UDF devolve o struct `(numero_extraido, extracao_sucesso)`. Em falha, mantém a entrada. Entrada falsy, como nulo ou vazio, recebe `5599999999999` e `False`. |
| [REST] | `_extract_phone_numbers` | Se existir `_numero_origem_original` ou `_numero_destino_original`, o valor sobrescreve `numero_origem` ou `numero_destino` depois da UDF, e a coluna auxiliar é removida. |
| [AUT] | [`_add_tn_validation_status`](../src/teleutils/core/transformers/base_transformer.py#L499) | Classifica `_autenticacao` por prefixo: `verstat=TN-Validation-P` → `TN-Validation-Passed`, `verstat=TN-Validation-F` → `TN-Validation-Failed`, `verstat=No-TN-Validation` → `No-TN-Validation`; os demais valores, inclusive nulo, viram `NULL`. Sem a coluna `_autenticacao`, cria `NULL` string. |
| [CH] | [`_fill_primary_key_columns`](../src/teleutils/core/transformers/base_transformer.py#L574) | Para as 15 colunas da chave: `coalesce(cast(col, tipo do contrato), padrão)`. O padrão é `MIN_SAFE_DATE` para timestamps, `0` para tipos numéricos e `__NULL__` para os demais. Um valor que o cast converte em nulo também recebe o padrão. |
| [REF] | [`_add_source_file_reference_date`](../src/teleutils/core/transformers/base_transformer.py#L379) | Ver a seção 2.3. |
| [META] | [`add_source_metadata`](../src/teleutils/core/extractors/_extractors_utils.py#L97) | Ver a seção 2.4. |
| [SEL] | [`_select_transformed_columns`](../src/teleutils/core/transformers/base_transformer.py#L671) | `cast(tipo)` + `alias(nome final)` na ordem de `TARGET_SCHEMA`. As demais colunas são descartadas. |

### 2.2 Contrato final (lista independente de colunas finais)

A lista vem de [`TARGET_SCHEMA`](../src/teleutils/_config.py#L118). A ordem das entradas define a ordem da projeção final. A chave primária vem de [`PRIMARY_KEY_COLUMNS`](../src/teleutils/_config.py#L95).

| # | Coluna intermediária (chave) | Coluna final | Tipo final | Chave primária |
| --: | :-- | :-- | :-- | :-- |
| 1 | `referencia` | `co_referencia` | `string` | Sim |
| 2 | `referencia_sip` | `co_referencia_sip` | `string` | Sim |
| 3 | `data_hora_referencia` | `dh_referencia` | `timestamp_ntz` | Sim |
| 4 | `data_hora` | `dh_chamada` | `timestamp_ntz` | Sim |
| 5 | `data_hora_fim` | `dh_fim_chamada` | `timestamp_ntz` | Sim |
| 6 | `duracao` | `qt_duracao_segundos` | `integer` | Sim |
| 7 | `numero_origem_extraido` | `co_numero_origem` | `string` | Sim |
| 8 | `sucesso_extracao_origem` | `ic_numero_origem_valido` | `boolean` | Não |
| 9 | `numero_origem` | `co_numero_origem_original` | `string` | Sim |
| 10 | `numero_destino_extraido` | `co_numero_destino` | `string` | Sim |
| 11 | `sucesso_extracao_destino` | `ic_numero_destino_valido` | `boolean` | Não |
| 12 | `numero_destino` | `co_numero_destino_original` | `string` | Sim |
| 13 | `resultado_chamada` | `de_resultado_chamada` | `string` | Sim |
| 14 | `codigo_resposta_sip` | `co_resposta_sip` | `string` | Não |
| 15 | `autenticacao` | `no_autenticacao` | `string` | Não |
| 16 | `prestadora` | `no_prestadora_cdr` | `string` | Não |
| 17 | `rota_entrada` | `co_rota_entrada` | `string` | Sim |
| 18 | `rota_saida` | `co_rota_saida` | `string` | Sim |
| 19 | `bilhetador` | `co_bilhetador` | `string` | Sim |
| 20 | `celula_origem` | `co_cgi_origem` | `string` | Não |
| 21 | `celula_origem_hex` | `co_cgi_origem_hex` | `string` | Não |
| 22 | `tecnologia_celula_origem` | `no_tecnologia_celula_origem` | `string` | Não |
| 23 | `imei_origem` | `co_imei_origem` | `string` | Não |
| 24 | `imsi_origem` | `co_imsi_origem` | `string` | Não |
| 25 | `ip_origem` | `ed_ip_origem` | `string` | Não |
| 26 | `porta_ip_origem` | `nu_porta_ip_origem` | `integer` | Não |
| 27 | `celula_destino` | `co_cgi_destino` | `string` | Não |
| 28 | `celula_destino_hex` | `co_cgi_destino_hex` | `string` | Não |
| 29 | `tecnologia_celula_destino` | `no_tecnologia_celula_destino` | `string` | Não |
| 30 | `imei_destino` | `co_imei_destino` | `string` | Não |
| 31 | `imsi_destino` | `co_imsi_destino` | `string` | Não |
| 32 | `ip_destino` | `ed_ip_destino` | `string` | Não |
| 33 | `porta_ip_destino` | `nu_porta_ip_destino` | `integer` | Não |
| 34 | `agente_usuario` | `de_agente_usuario` | `string` | Não |
| 35 | `esquema` | `co_esquema_extracao` | `string` | Não |
| 36 | `tipo_cdr` | `no_tipo_cdr` | `string` | Não |
| 37 | `arquivo_origem` | `no_arquivo_origem` | `string` | Não |
| 38 | `data_referencia_arquivo` | `dt_referencia_arquivo_origem` | `date` | Não |
| 39 | `tipo_chamada` | `no_tipo_chamada` | `string` | Sim |

### 2.3 Pipeline comum

[`_apply_standard_pipeline`](../src/teleutils/core/transformers/base_transformer.py#L621) é chamado por todos os 17 fluxos, nesta ordem:

1. **`_fill_missing_columns`** ([NUL]): garante as 39 chaves de `TARGET_SCHEMA`. Também cria, ainda nulas, as saídas da UDF e `data_referencia_arquivo`, que são sobrescritas depois.
2. **`_format_date_time`** ([DUR], [TS], [FIM]): normaliza `duracao`, `data_hora` e `data_hora_referencia`. Quando `ref_date_time_fmt` está vazio, `data_hora_referencia` usa a máscara de `data_hora`; só o Italtel informa uma máscara própria. Em seguida, calcula `data_hora_fim` com os valores já normalizados.
3. **`_extract_phone_numbers`** ([UDF], [REST]): aplica a UDF a `numero_origem` e `numero_destino`, cria `numero_*_extraido` e `sucesso_extracao_*` e, em seguida, faz a restauração.
4. **`_add_tn_validation_status`** ([AUT]).
5. **`_fill_primary_key_columns`** ([CH]): `tipo_chamada`, `referencia`, `referencia_sip`, `data_hora_referencia`, `data_hora`, `data_hora_fim`, `duracao`, `numero_origem_extraido`, `numero_origem`, `numero_destino_extraido`, `numero_destino`, `resultado_chamada`, `rota_entrada`, `rota_saida` e `bilhetador`.
6. **`_add_source_file_reference_date`** ([REF]):
   - filtra linhas com `arquivo_origem` não nulo e `data_hora != MIN_SAFE_DATE`;
   - agrupa por `arquivo_origem` e `to_date(data_hora)` e conta;
   - escolhe por arquivo `max_by(data, struct(count, data))`, ou seja, a data mais frequente e, em empate, a mais recente;
   - descarta a `data_referencia_arquivo` já existente (criada nula em [NUL]) e a recalcula; a coluna resultante fica ao final do schema (`select("cdr.*", ...)`) e é mapeada em `TARGET_SCHEMA` para `dt_referencia_arquivo_origem`.
   - faz `left join` por `arquivo_origem` com todas as linhas.

   Linhas com `arquivo_origem` nulo ou de arquivos sem data elegível recebem `NULL`. Linhas com `data_hora = MIN_SAFE_DATE` recebem a data do seu arquivo, se houver. O agrupamento usa o valor de `arquivo_origem`, e não o caminho completo. Arquivos homônimos no mesmo processamento compartilham a referência.

### 2.4 Extração e metadados

**Operações comuns da extração Parquet** ([`CDRParquetExtractor.extract_dataframe`](../src/teleutils/core/extractors/parquet_extractors.py#L274)):

- lê com `mergeSchema=true` e `ignoreCorruptFiles=true`;
- cria `__teleutils_source_path` com `_metadata.file_path` quando ela não existe; se houver coluna física `_metadata`, usa `input_file_name()` como fallback;
- projeta na ordem de `column_mapping`, com `alias` para o nome de destino. Nomes com ponto são acessados entre crases, como coluna literal de nível superior;
- cria as colunas mapeadas ausentes como `lit(None).cast("string")`, com aviso;
- quando o contrato define `fill_char`, aplica `regexp_replace(col, fill_char + "+$", "")` a todas as colunas mapeadas. Entre os layouts Parquet, somente `stfc_sigma_claro` usa `fill_char="-"`;
- executa [META]. A seguir, se `unique=True`, aplica `dropDuplicates()`; por fim, remove `_tipo_cdr`. Não há cast explícito dos tipos de origem.

**Operações comuns da extração de texto** ([`CDRTextExtractor.extract_dataframe`](../src/teleutils/core/extractors/text_extractors.py#L257)):

- **Leitor CSV** (`read_as_text=False`): usa `sep=delimiter`, `header`, `schema`, `inferSchema=False`, `ignoreLeadingWhiteSpace=True` e `ignoreTrailingWhiteSpace=True`. O caminho vem de `_metadata.file_path`. Sem `column_sizes`, seleciona por índice de base 0 os campos lidos e aplica `alias`.
- **Leitor `text`** (`read_as_text=True`): produz a coluna `value` por linha e o caminho de `_metadata.file_path`.
- **Largura fixa** (`column_sizes` não vazio): `substring(value, posição, largura)`, seguido de `regexp_replace(fill_char + "+$", "")` quando há `fill_char` e de `trim`. Entre os layouts de texto, `fill_char="-"` é usado por `stfc_7n_oi`, `stfc_tropico_oi` e `stfc_axe_claro`. AXE e PCL obtêm `value` pelo leitor CSV com `schema="value string"`; veja a seção 8.
- **Ordem:** [META] é aplicado antes do filtro `lines_to_keep`. Depois do filtro, `_tipo_cdr` é removida.

**Metadados ([META]).** A coluna interna `__teleutils_source_path` é a entrada de `parse_url(..., 'PATH')`. No Parquet, uma coluna interna já presente na origem é mantida; se não existir, o extrator usa `_metadata.file_path` ou, quando há uma coluna física `_metadata`, `input_file_name()`. No texto, o extrator usa `_metadata.file_path`. O caminho é dividido por `/`; os segmentos são decodificados com `url_decode`, preservando `+` literal.

| Coluna | Regra |
| :-- | :-- |
| `esquema` | `lit(cdr_schema)`, ou seja, a chave do catálogo. |
| `prestadora` | Argumento `operator`, quando não vazio; caso contrário, o segmento `-4` do caminho. |
| `servico` | Argumento `service` ou segmento `-3`. Não pertence a `TARGET_SCHEMA` e é descartada em [SEL]. |
| `tipo_cdr` | Quando o catálogo mapeia `_tipo_cdr`, usa essa coluna mesmo se for nula, como em Huawei VoLTE TIM, Sigma Claro e FCDR Vivo. Caso contrário, usa o argumento `cdr_type` ou o segmento `-2`. |
| `arquivo_origem` | Quando o catálogo mapeia `arquivo_origem`, como em Ericsson VoLTE Vivo e Sigma Claro, usa `coalesce(arquivo_origem, nome inferido)`. Caso contrário, usa o último segmento do caminho. |

A verificação por `filter(...).limit(1).collect()` abrange apenas `prestadora`, `servico` e `tipo_cdr` quando inferidos. Nulo ou vazio após `trim` levanta `ValueError`. Argumentos explícitos e `_tipo_cdr` dispensam essa verificação. `arquivo_origem` não é validado por essa ação: quando há campo mapeado, o `coalesce` só recorre ao nome inferido se o campo for nulo, não se estiver vazio.


# 3. Transformações por formato de origem

Cada fluxo tem uma tabela com uma linha para cada uma das 39 colunas finais, na ordem do contrato. A coluna “Operações e condições” integra o detalhamento por coluna do fluxo. O detalhamento transversal de cada coluna final está na seção 4.

## 3.1 `transform_smp_ericsson_gsm`

### Descrição

Layout Parquet `smp_ericsson_gsm`, em [`transform_smp_ericsson_gsm`](../src/teleutils/core/transformers/transformers.py#L537). O método converte a duração `HH:mm:ss` em segundos, compõe as datas, as células de origem e destino, os IMSIs e os IMEIs a partir de componentes separados e aplica o pipeline comum com a máscara `yy-MM-dd HH:mm:ss`. O parâmetro `output_format` é validado por `_check_output_format`. O orquestrador usa o padrão `default`.

### Fluxo resumido

```text
Parquet Teleparser (colunas com ponto, ex.: callingPartyNumber.digits)
→ CDRParquetExtractor: seleção + alias; ausentes como NULL string; metadados
→ duracao: HH:mm:ss → segundos
→ _concat_date_time(stop_date="_data"): data_hora = _data + _hora; data_hora_fim = _data + _hora_fim
→ _build_composite_column: celula_*, imsi_*, imei_*
→ _apply_standard_pipeline("yy-MM-dd HH:mm:ss") → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `networkCallReference` | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `dateForStartOfCharge`; `timeForStartOfCharge` | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `yy-MM-dd HH:mm:ss` → [CH]. |
| `dateForStartOfCharge`; `timeForStopOfCharge`; se o término composto for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `_concat_date_time` com `_data` + `_hora_fim` → [FIM] (`yy-MM-dd HH:mm:ss`) → [CH]. |
| `chargeableDuration` | `duracao` | `duracao` (inteiro, segundos) | `qt_duracao_segundos` | Transformação: `substring` 1/4/7 (largura 2) → `cast int` × 3600/60/1, soma; `when(isNotNull)`, `otherwise(0)`, `cast int` → [DUR] → [CH]. |
| `callingPartyNumber.digits` (nome literal com ponto) | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `callingPartyNumber.digits` (nome literal com ponto) | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `callingPartyNumber.digits` (nome literal com ponto) | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `calledPartyNumber.digits` (nome literal com ponto) | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `calledPartyNumber.digits` (nome literal com ponto) | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `calledPartyNumber.digits` (nome literal com ponto) | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| Não aplicável | Não aplicável | `resultado_chamada` criada nula [NUL] | `de_resultado_chamada` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `incomingRoute` | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `outgoingRoute` | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `exchangeIdentity` | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| `firstCallingLocationInformation.mcc` (nome literal com ponto); `firstCallingLocationInformation.mnc` (nome literal com ponto); `firstCallingLocationInformation.lac` (nome literal com ponto); `firstCallingLocationInformation.ci_sac` (nome literal com ponto) | `celula_origem_mcc`, `celula_origem_mnc`, `celula_origem_lac`, `celula_origem_ci_sac` | `celula_origem` | `co_cgi_origem` | Transformação: `_build_composite_column('-')`; LAC e CI/SAC com `lpad(5,'0')` (trunca maiores); qualquer componente nulo/branco → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| `callingSubscriberIMEI.type_allocation_code` (nome literal com ponto); `callingSubscriberIMEI.serial_number` (nome literal com ponto) | `imei_origem_tac`, `imei_origem_sn` | `imei_origem` | `co_imei_origem` | Transformação: `_build_composite_column('')` (TAC+SN, sem separador nem preenchimento); componente nulo/branco → `NULL`. |
| `callingSubscriberIMSI.mcc` (nome literal com ponto); `callingSubscriberIMSI.mnc` (nome literal com ponto); `callingSubscriberIMSI.msin` (nome literal com ponto) | `imsi_origem_mcc`, `imsi_origem_mnc`, `imsi_origem_msin` | `imsi_origem` | `co_imsi_origem` | Transformação: `_build_composite_column('')` (MCC+MNC+MSIN, sem separador nem preenchimento); componente nulo/branco → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| `firstCalledLocationInformation.mcc` (nome literal com ponto); `firstCalledLocationInformation.mnc` (nome literal com ponto); `firstCalledLocationInformation.lac` (nome literal com ponto); `firstCalledLocationInformation.ci_sac` (nome literal com ponto) | `celula_destino_mcc`, `celula_destino_mnc`, `celula_destino_lac`, `celula_destino_ci_sac` | `celula_destino` | `co_cgi_destino` | Transformação: `_build_composite_column('-')`; LAC e CI/SAC com `lpad(5,'0')` (trunca maiores); qualquer componente nulo/branco → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| `calledSubscriberIMEI.type_allocation_code` (nome literal com ponto); `calledSubscriberIMEI.serial_number` (nome literal com ponto) | `imei_destino_tac`, `imei_destino_sn` | `imei_destino` | `co_imei_destino` | Transformação: `_build_composite_column('')` (TAC+SN, sem separador nem preenchimento); componente nulo/branco → `NULL`. |
| `calledSubscriberIMSI.mcc` (nome literal com ponto); `calledSubscriberIMSI.mnc` (nome literal com ponto); `calledSubscriberIMSI.msin` (nome literal com ponto) | `imsi_destino_mcc`, `imsi_destino_mnc`, `imsi_destino_msin` | `imsi_destino` | `co_imsi_destino` | Transformação: `_build_composite_column('')` (MCC+MNC+MSIN, sem separador nem preenchimento); componente nulo/branco → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'smp_ericsson_gsm'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `CallModule` | `tipo_chamada` | Mantida sem alteração | `no_tipo_chamada` | Cópia → [CH]. |

### Regras específicas

- A duração usa `substring` nas posições 1, 4 e 7, com largura 2, sem validar o padrão. Com `spark.sql.ansi.enabled=false`, componentes não numéricos produzem `NULL` no `cast int`; a soma nula chega ao pipeline e recebe `0` em [DUR]. Com ANSI ativado, esse `cast int` de texto não numérico pode falhar antes de [DUR], que usa `try_cast` (seção 8).
- `status_chamada` (`callPosition`) é extraída, mas não é lida e não pertence ao contrato.
- O ramo `output_format == "tim"`, que desativa o `lpad` de LAC e CI/SAC, é inalcançável. `"tim"` não está em `_VALID_OUTPUT_FORMATS` e é rejeitado antes.

### Funções auxiliares específicas

Não há função auxiliar exclusiva. O método usa [`_check_output_format`](#_check_output_format-e-_valid_output_formats) e as funções comuns `_concat_date_time` e `_build_composite_column`.

## 3.2 `transform_smp_nokia_gsm`

### Descrição

Layout Parquet `smp_nokia_gsm`, em [`transform_smp_nokia_gsm`](../src/teleutils/core/transformers/transformers.py#L661). O método reduz várias durações a uma só e escolhe o início, o término e os números conforme o tipo de registro. Também compõe as células com MCC e MNC imputados pela prestadora e classifica a causa de término. A máscara é `dd/MM/yyyy HH:mm:ss`.

### Fluxo resumido

```text
Parquet Nokia → CDRParquetExtractor (34 colunas mapeadas) + metadados
→ duracao = coalesce(_duracao_* com 'FFFFFF' → NULL)
→ data_hora = coalesce(data_hora_alocacao_canal, data_hora_referencia)
→ data_hora_fim: UCA → coalesce(data_hora_desconexao, data_hora_fim)
→ numero_origem = coalesce(numero_origem, numero_origem_original)
→ numero_destino: FORW → numero_origem_encaminhamento
→ celula_* = 724-MNC(prestadora)-LAC-CI
→ resultado_chamada por faixas → pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `call_reference` | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| `call_reference_time` | `data_hora_referencia` | Mantida até o pipeline | `dh_referencia` | Transformação: [TS] `dd/MM/yyyy HH:mm:ss` → [CH]. |
| `in_channel_allocated_time`; `call_reference_time` | `data_hora_alocacao_canal`, `data_hora_referencia` | `data_hora` (texto escolhido) → timestamp | `dh_chamada` | Transformação: `coalesce(data_hora_alocacao_canal, data_hora_referencia)` sobre o texto bruto → [TS] `dd/MM/yyyy HH:mm:ss` → [CH]. |
| `charging_end_time`; `release_time`; `record_type` (condição); se o término escolhido for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `data_hora_fim`, `data_hora_desconexao`, `tipo_chamada` | `data_hora_fim` (texto escolhido) → timestamp | `dh_fim_chamada` | Transformação condicional: se a coluna `data_hora_desconexao` existe, `tipo_chamada == 'UCA'` → `coalesce(data_hora_desconexao, data_hora_fim)`; senão `data_hora_fim` → [FIM] → [CH]. |
| `orig_mcz_duration`; `term_mcz_duration`; `forw_mcz_duration`; `roam_mcz_duration`; `iaz_duration`; `oaz_duration`; `chargeable_duration`; `char_band_duration` | `_duracao_orig_mcz`, `_duracao_term_mcz`, `_duracao_forw_mcz`, `_duracao_roam_mcz`, `_duracao_iaz`, `_duracao_oaz`, `_duracao_tarifavel`, `_duracao_banda_tarifavel` | `duracao` | `qt_duracao_segundos` | Transformação: cada `_duracao*` com `'FFFFFF'` → `NULL`; `coalesce` na ordem das colunas do DataFrame → [DUR] → [CH]. |
| `calling_number`; `orig_calling_number` | `numero_origem`, `numero_origem_original` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: `coalesce(numero_origem, numero_origem_original)` → [UDF] campo `numero_extraido` → [CH]. |
| `calling_number`; `orig_calling_number` | `numero_origem`, `numero_origem_original` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: `coalesce(numero_origem, numero_origem_original)` → [UDF] campo `extracao_sucesso`. |
| `calling_number`; `orig_calling_number` | `numero_origem`, `numero_origem_original` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | `coalesce(numero_origem, numero_origem_original)`; sem restauração → [CH]. |
| `called_number`; `forwarding_number`; `record_type` (condição) | `numero_destino`, `numero_origem_encaminhamento`, `tipo_chamada` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: `tipo_chamada == 'FORW'` → `numero_origem_encaminhamento`; senão `numero_destino` → [UDF] campo `numero_extraido` → [CH]. |
| `called_number`; `forwarding_number`; `record_type` (condição) | `numero_destino`, `numero_origem_encaminhamento`, `tipo_chamada` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: `tipo_chamada == 'FORW'` → `numero_origem_encaminhamento`; senão `numero_destino` → [UDF] campo `extracao_sucesso`. |
| `called_number`; `forwarding_number`; `record_type` (condição) | `numero_destino`, `numero_origem_encaminhamento`, `tipo_chamada` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | `tipo_chamada == 'FORW'` → `numero_origem_encaminhamento`; senão `numero_destino`; sem restauração → [CH]. |
| `cause_for_termination` | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: faixas numéricas 0x0000–0x03FF `normal clearing`, 0x0400–0x07FF `internal congestion`, 0x0800–0x0BFF `external congestion`, 0x0C00–0x0FFF `subscriber errors`, ≥ 0x1000 `event codes`; senão `NULL` → [CH]. Comparação com literais inteiros (ver seção 8). |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `in_circuit_group` | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `out_circuit_group` | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `exchange_id` | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| `calling_subs_first_lac`; `calling_subs_first_ci`; constante `DEFAULT_MCC`; metadado `prestadora` | `celula_origem_lac`, `celula_origem_ci`, `prestadora` | `_nokia_mnc` (removida) → `celula_origem` | `co_cgi_origem` | Transformação: `_build_composite_column('-', (lit('724'), _nokia_mnc, LAC, CI))`; MNC `'05'` se `prestadora == 'claro'`, `'34'` se `'algar'`, senão `NULL` (célula nula); LAC/CI com `lpad(5,'0')`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| `calling_imei` | `imei_origem` | Mantida sem alteração | `co_imei_origem` | Cópia. |
| `calling_imsi` | `imsi_origem` | Mantida sem alteração | `co_imsi_origem` | Cópia. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| `called_subs_first_lac`; `called_subs_first_ci`; constante `DEFAULT_MCC`; metadado `prestadora` | `celula_destino_lac`, `celula_destino_ci`, `prestadora` | `_nokia_mnc` (removida) → `celula_destino` | `co_cgi_destino` | Transformação: `_build_composite_column('-', (lit('724'), _nokia_mnc, LAC, CI))`; MNC `'05'` se `prestadora == 'claro'`, `'34'` se `'algar'`, senão `NULL` (célula nula); LAC/CI com `lpad(5,'0')`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| `called_imei` | `imei_destino` | Mantida sem alteração | `co_imei_destino` | Cópia. |
| `called_imsi` | `imsi_destino` | Mantida sem alteração | `co_imsi_destino` | Cópia. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'smp_nokia_gsm'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `record_type` | `tipo_chamada` | Mantida sem alteração | `no_tipo_chamada` | Cópia → [CH]. Também controla `UCA` e `FORW`. |

### Regras específicas

- **Ordem das durações:** é a ordem das colunas do DataFrame, que segue a projeção do catálogo: `_duracao_orig_mcz`, `_duracao_term_mcz`, `_duracao_forw_mcz`, `_duracao_roam_mcz`, `_duracao_iaz`, `_duracao_oaz`, `_duracao_tarifavel` e `_duracao_banda_tarifavel`. O método não verifica se existe ao menos uma coluna `_duracao*`.
- **Escolha do início:** o `coalesce` atua sobre os valores brutos, antes do parsing. Uma `data_hora_alocacao_canal` não nula, mas inválida, não recorre a `data_hora_referencia` e resulta em `MIN_SAFE_DATE`.
- **Desconexão:** o teste `"data_hora_desconexao" in df.columns` é sempre verdadeiro para entradas do extrator, que cria as colunas mapeadas ausentes.
- **Prestadora:** a comparação de `prestadora` é exata, com `'claro'` ou `'algar'`. O valor vem do argumento `operator` ou do caminho.
- **Colunas descartadas:** `numero_destino_original`, `numero_conectado`, `numero_destino_encaminhamento`, `perfil_prestadora`, `data_hora_alocacao_canal` e `data_hora_desconexao`. `numero_origem_original` só alimenta o `coalesce`; o nome sem sublinhado inicial não ativa [REST].

### Funções auxiliares específicas

Não há função auxiliar exclusiva. O método usa `_build_composite_column` e as constantes `DEFAULT_MCC`, `CLARO_MNC` e `ALGAR_MNC` por meio de [`CDRTransformer.__init__`](#cdrtransformer__init__).

## 3.3 `transform_smp_huawei_volte_tim`

### Descrição

Layout Parquet `smp_huawei_volte_tim`, em [`transform_smp_huawei_volte_tim`](../src/teleutils/core/transformers/transformers.py#L835). Os registros são separados pelo tipo (`tipo_cdr`, vindo de `recordType`) em `aTSRecord` e `iBCFRecord`, e pelo papel do nó (`tipo_chamada`, vindo de `role-of-Node`). O método extrai números e autenticação de campos JSON e URIs SIP, decodifica a célula da informação de rede, filtra IMEI e IMSI e classifica o código de retorno. A máscara é `yyyy-MM-dd HH:mm:ss`.

### Fluxo resumido

```text
Parquet Huawei → CDRParquetExtractor; recordType → _tipo_cdr → tipo_cdr (META)
→ data_hora/data_hora_fim = left(..., 19)
→ números: ATS (tEL-URI, pares invertidos) | IBCF (regex sip:) | outro → NULL
→ _numero_*_original (bruto ATS ou resultado IBCF) para restauração
→ _autenticacao: verstat=... (ATS de _numero_origem_auth; IBCF de _numero_origem_ats_ibcf)
→ _extract_cell_info(_informacao_rede) → _format_cell_id(smp_huawei_volte_tim)
→ _imei filtrado; _imsi de from_json(...).getItem(0)
→ atribuição por papel: oRIGINATING-ROLE → *_origem; tERMINATING-ROLE → *_destino
→ _resultado_chamada inteiro → codigo_resposta_sip (≥ 200) e resultado_chamada
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `network-Call-Reference` | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| `iMS-Charging-Identifier` | `referencia_sip` | Mantida sem alteração | `co_referencia_sip` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `serviceRequestTimeStamp` | `data_hora` | `data_hora` (19 caracteres) → timestamp | `dh_chamada` | Transformação: `left(data_hora, 19)` → [TS] `yyyy-MM-dd HH:mm:ss` → [CH]. |
| `serviceDeliveryEndTimeStamp`; se o término recortado for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `data_hora_fim` | `data_hora_fim` (19 caracteres) → timestamp | `dh_fim_chamada` | Transformação: `left(data_hora_fim, 19)` → [FIM] → [CH]. |
| `duration` | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `list-Of-Calling-Party-Address`; `recordType` | `_numero_origem_ats_ibcf`, `tipo_cdr` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: ATS: `get_json_object('$[0].tEL-URI')` + `regexp_replace('(.)(.)','$2$1')`; IBCF: `get_json_object('$[0].sIP-URI')` + `regexp_extract('sip:([0-9]+)[@;]',1)`; outro tipo → `NULL` → [UDF] campo `numero_extraido` → [CH]. |
| `list-Of-Calling-Party-Address`; `recordType` | `_numero_origem_ats_ibcf`, `tipo_cdr` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: ATS: `get_json_object('$[0].tEL-URI')` + `regexp_replace('(.)(.)','$2$1')`; IBCF: `get_json_object('$[0].sIP-URI')` + `regexp_extract('sip:([0-9]+)[@;]',1)`; outro tipo → `NULL` → [UDF] campo `extracao_sucesso`. |
| `list-Of-Calling-Party-Address`; `recordType` | `_numero_origem_ats_ibcf`, `tipo_cdr` | `_numero_origem_original` → `numero_origem` (restaurada após a UDF) | `co_numero_origem_original` | Transformação condicional: `_numero_origem_original` = ATS: `tEL-URI` bruto; senão `numero_origem` pré-UDF (IBCF: resultado da regex; outro tipo: `NULL`) → [REST] → [CH]. |
| `called-Party-Address_tEL-URI`; `called-Party-Address_sIP-URI`; `recordType` | `_numero_destino_ats`, `_numero_destino_ibcf`, `tipo_cdr` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: ATS: `regexp_replace(_numero_destino_ats,'(.)(.)','$2$1')`; IBCF: `regexp_extract(_numero_destino_ibcf,'sip:([0-9]+)[@;]',1)`; outro tipo → `NULL` → [UDF] campo `numero_extraido` → [CH]. |
| `called-Party-Address_tEL-URI`; `called-Party-Address_sIP-URI`; `recordType` | `_numero_destino_ats`, `_numero_destino_ibcf`, `tipo_cdr` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: ATS: `regexp_replace(_numero_destino_ats,'(.)(.)','$2$1')`; IBCF: `regexp_extract(_numero_destino_ibcf,'sip:([0-9]+)[@;]',1)`; outro tipo → `NULL` → [UDF] campo `extracao_sucesso`. |
| `called-Party-Address_tEL-URI`; `called-Party-Address_sIP-URI`; `recordType` | `_numero_destino_ats`, `_numero_destino_ibcf`, `tipo_cdr` | `_numero_destino_original` → `numero_destino` (restaurada após a UDF) | `co_numero_destino_original` | Transformação condicional: `_numero_destino_original` = ATS: `_numero_destino_ats` bruto; senão `numero_destino` pré-UDF → [REST] → [CH]. |
| `serviceReasonReturnCode`; `recordType` | `_resultado_chamada`, `tipo_cdr` | `_resultado_chamada` (inteiro) → `resultado_chamada` | `de_resultado_chamada` | Transformação: IBCF `regexp_extract('SIP;cause=([0-9]+);',1)` + `cast int`; demais `cast int`; classificação em faixas/códigos (seção 3.3); sem correspondência → `NULL` → [CH]. |
| `serviceReasonReturnCode`; `recordType` | `_resultado_chamada`, `tipo_cdr` | `_resultado_chamada` (inteiro) → `codigo_resposta_sip` (inteiro) | `co_resposta_sip` | Transformação: mesmo inteiro de `_resultado_chamada`; `when(>= 200)`, senão `NULL`. |
| `calling-Party-Address-Generic`; `list-Of-Calling-Party-Address`; `recordType` | `_numero_origem_auth`, `_numero_origem_ats_ibcf`, `tipo_cdr` | `_autenticacao` | `no_autenticacao` | Transformação: ATS `regexp_extract(_numero_origem_auth, '(verstat=[a-zA-Z\-]+)', 0)`; IBCF mesmo padrão sobre o texto de `_numero_origem_ats_ibcf`; captura vazia ou outro tipo → `NULL` → [AUT]. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `specifiedTreatmentField_incoming-Route` | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `specifiedTreatmentField_outgoing-Route` | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `nodeAddress_domainName` | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| `accessNetworkInformation`; `role-of-Node` | `_informacao_rede`, `tipo_chamada` | `_id_celula_hex` → `_id_celula` | `co_cgi_origem` | Transformação: `_extract_cell_info` → `_format_cell_id(output_format='smp_huawei_volte_tim')` → `when(tipo_chamada == 'oRIGINATING-ROLE')`, senão `NULL`. |
| `accessNetworkInformation`; `role-of-Node` | `_informacao_rede`, `tipo_chamada` | `_id_celula_hex` | `co_cgi_origem_hex` | Transformação: `_extract_cell_info` (`regexp_extract('3gpp=([0-9a-fA-F]+);?',1)`; sem correspondência → `''`) → `when(tipo_chamada == 'oRIGINATING-ROLE')`, senão `NULL`. |
| `accessNetworkInformation`; `role-of-Node` | `_informacao_rede`, `tipo_chamada` | `_tecnologia_celula` | `no_tecnologia_celula_origem` | Transformação: `_extract_cell_info` (`split(';')[0]`) → `when(tipo_chamada == 'oRIGINATING-ROLE')`, senão `NULL`. |
| `private-User-Equipment-Info_private-User-Equipment-Info-Type`; `private-User-Equipment-Info_private-User-Equipment-Info-Value`; `role-of-Node` | `_info_imei`, `_imei`, `tipo_chamada` | `_imei` (filtrado) | `co_imei_origem` | Transformação: `_imei` se `_info_imei == 'iMEI'`, senão `NULL` → `when(tipo_chamada == 'oRIGINATING-ROLE')`, senão `NULL`. |
| `list-of-subscription-ID`; `role-of-Node` | `_info_imsi`, `tipo_chamada` | `_imsi_parsed` (removida) → `_imsi` | `co_imsi_origem` | Transformação: `from_json(array<struct<info_type,info_value>>).getItem(0)`; `info_value` se `info_type == 'eND-USER-IMSI'` → `when(tipo_chamada == 'oRIGINATING-ROLE')`, senão `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| `accessNetworkInformation`; `role-of-Node` | `_informacao_rede`, `tipo_chamada` | `_id_celula_hex` → `_id_celula` | `co_cgi_destino` | Transformação: `_extract_cell_info` → `_format_cell_id(output_format='smp_huawei_volte_tim')` → `when(tipo_chamada == 'tERMINATING-ROLE')`, senão `NULL`. |
| `accessNetworkInformation`; `role-of-Node` | `_informacao_rede`, `tipo_chamada` | `_id_celula_hex` | `co_cgi_destino_hex` | Transformação: `_extract_cell_info` (`regexp_extract('3gpp=([0-9a-fA-F]+);?',1)`; sem correspondência → `''`) → `when(tipo_chamada == 'tERMINATING-ROLE')`, senão `NULL`. |
| `accessNetworkInformation`; `role-of-Node` | `_informacao_rede`, `tipo_chamada` | `_tecnologia_celula` | `no_tecnologia_celula_destino` | Transformação: `_extract_cell_info` (`split(';')[0]`) → `when(tipo_chamada == 'tERMINATING-ROLE')`, senão `NULL`. |
| `private-User-Equipment-Info_private-User-Equipment-Info-Type`; `private-User-Equipment-Info_private-User-Equipment-Info-Value`; `role-of-Node` | `_info_imei`, `_imei`, `tipo_chamada` | `_imei` (filtrado) | `co_imei_destino` | Transformação: `_imei` se `_info_imei == 'iMEI'`, senão `NULL` → `when(tipo_chamada == 'tERMINATING-ROLE')`, senão `NULL`. |
| `list-of-subscription-ID`; `role-of-Node` | `_info_imsi`, `tipo_chamada` | `_imsi_parsed` (removida) → `_imsi` | `co_imsi_destino` | Transformação: `from_json(array<struct<info_type,info_value>>).getItem(0)`; `info_value` se `info_type == 'eND-USER-IMSI'` → `when(tipo_chamada == 'tERMINATING-ROLE')`, senão `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| `user-Agent-Value` | `agente_usuario` | Mantida sem alteração | `de_agente_usuario` | Cópia. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'smp_huawei_volte_tim'`. |
| `recordType` | `_tipo_cdr` → `tipo_cdr` (removida `_tipo_cdr`) | Mantida sem alteração | `no_tipo_cdr` | Cópia: [META] usa `_tipo_cdr` mesmo se nula; argumento e caminho ignorados. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `role-of-Node` | `tipo_chamada` | Mantida sem alteração | `no_tipo_chamada` | Cópia → [CH]. Também define o papel (`oRIGINATING-ROLE`/`tERMINATING-ROLE`). |

### Regras específicas

**Números.** A inversão `regexp_replace('(.)(.)', '$2$1')` troca os caracteres de cada par. Um caractere final sem par permanece. Não há recorte de prefixo antes da UDF. A regex IBCF `sip:([0-9]+)[@;]` retorna `''` quando não encontra correspondência em texto não nulo, e esse `''` também é restaurado como valor original.

| `tipo_cdr` | Entrada da UDF (`numero_*`) | `co_numero_*_original` |
| :-- | :-- | :-- |
| `aTSRecord` | Texto com pares invertidos (`$[0].tEL-URI` na origem; `_numero_destino_ats` no destino) | Texto bruto, sem inversão |
| `iBCFRecord` | Dígitos da regex SIP (`$[0].sIP-URI` na origem; `_numero_destino_ibcf` no destino) | O mesmo resultado da regex |
| Outro ou nulo | `NULL`, e a UDF devolve `5599999999999` e `False` | `NULL` → `__NULL__` |

**Código de retorno.** `_resultado_chamada` é convertido para inteiro: no IBCF, a partir de `SIP;cause=<dígitos>;`; nos demais tipos, diretamente. Ele é classificado assim:

| Faixa ou código | `resultado_chamada` |
| :-- | :-- |
| `-400 < x <= -300` | `Redirection` |
| `-300 < x <= -200` | `Final Response` |
| `-3`, `-2`, `-1` | `End of REGISTER dialog`, `End of SUBSCRIBE dialog`, `Successful transaction` |
| `0`, `1`, `2`, `3`, `4`, `5` | `Normal end of session`, `Unspecified error`, `Unsuccessful session setup`, `Internal error`, `Session timer timeout`, `CAC_REJECT` |
| `200` | `Normal end of session` |
| `201–299`, `300–399`, `400–499`, `500–599`, `600–699` | `Final Response`, `Redirection`, `Request failure`, `Server failure`, `Global failure` |
| Demais valores ou nulo | `NULL` → `__NULL__` |

`codigo_resposta_sip` recebe o mesmo inteiro quando é `>= 200` e se torna string em [SEL].

**Célula e papéis.** `_id_celula_hex` é o grupo de `3gpp=([0-9a-fA-F]+);?`. Sem correspondência, vale `''`: `celula_*_hex` pode ficar `''`, enquanto `celula_*` fica `NULL`, porque `_format_cell_id` converte `''` em nulo. Registros com papel diferente de `oRIGINATING-ROLE` e `tERMINATING-ROLE` ficam com célula, tecnologia, IMEI e IMSI nulos nos dois lados.

**IMSI.** `from_json` com `array<struct<info_type,info_value>>` seguido de `getItem(0)`. Só o primeiro objeto é examinado. Com ANSI desativado, um array vazio ou um JSON inválido resultam em nulo. Com ANSI ativado, um array vazio gera erro de índice (confirmado em teste sintético; ver seção 8).

### Funções auxiliares específicas

Não há função auxiliar exclusiva. O método usa `_extract_cell_info`, `_format_cell_id` (formato `smp_huawei_volte_tim`) e as constantes de módulo `_AUTH_EXTRACT_PATTERN` e `_CELL_EXTRACT_PATTERN`.

## 3.4 `transform_smp_ericsson_volte_vivo`

### Descrição

Layout Parquet `smp_ericsson_volte_vivo`, em [`transform_smp_ericsson_volte_vivo`](../src/teleutils/core/transformers/transformers.py#L1125). O método separa número e autenticação de `callingPartyNumber`, rotula os códigos de tipo e resultado, extrai a tecnologia, decodifica as células hexadecimais e remove os hífens dos IMEIs. A máscara é `yyyyMMdd HHmmss`.

### Fluxo resumido

```text
Parquet Vivo → CDRParquetExtractor (source_filename → arquivo_origem) + metadados
→ _concat_date_time(stop_date="_data")
→ _extract_cell_info(_informacao_rede_*) → tecnologia_celula_*
→ split(_numero_origem_original, ';'): [1] → numero_origem; [2] → _autenticacao
→ tipo_chamada e resultado_chamada rotulados; imei sem hífen
→ _format_cell_id(celula_*_hex) → celula_*
→ pipeline comum ([REST] devolve o texto completo a numero_origem) → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `networkCallReference` | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| `imsChargingIdentifier` | `referencia_sip` | Mantida sem alteração | `co_referencia_sip` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `dateForStartOfCharge`; `timeForStartOfCharge` | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `yyyyMMdd HHmmss` → [CH]. |
| `dateForStartOfCharge`; `timeForStopOfCharge`; se o término composto for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `_concat_date_time` com `_data` + `_hora_fim` → [FIM] (`yyyyMMdd HHmmss`) → [CH]. |
| `chargeableDurat` | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `callingPartyNumber` | `_numero_origem_original` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: `split(_numero_origem_original, ';')` → `try_element_at(_split, 1)` → [UDF] campo `numero_extraido` → [CH]. |
| `callingPartyNumber` | `_numero_origem_original` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: `split(_numero_origem_original, ';')` → `try_element_at(_split, 1)` → [UDF] campo `extracao_sucesso`. |
| `callingPartyNumber` | `_numero_origem_original` | `_numero_origem_original` → `numero_origem` (restaurada após a UDF) | `co_numero_origem_original` | Transformação condicional: `_numero_origem_original` (texto completo, inclusive `;verstat=...`) → [REST] → [CH]. |
| `calledPartyNumber` | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `calledPartyNumber` | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `calledPartyNumber` | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `callPosition` | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: `'1'` `callHasReachedCongestionOrBusyState`, `'2'` `callHasOnlyReachedThroughConnection`, `'3'` `b-AnswerHasBeenReceived`; senão valor recebido → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| `callingPartyNumber` | `_numero_origem_original` | `_split` (removida) → `_autenticacao` | `no_autenticacao` | Transformação: `try_element_at(split(_numero_origem_original, ';'), 2)` (nulo sem segundo trecho) → [AUT]. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `incomingRoute` | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `outgoingRoute` | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `exchangeIdentity` | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| `firstCallingLocInf` | `celula_origem_hex` | `celula_origem` | `co_cgi_origem` | Transformação: `_format_cell_id(celula_origem_hex, output_format='default')`. |
| `firstCallingLocInf` | `celula_origem_hex` | Mantida sem alteração | `co_cgi_origem_hex` | Cópia. |
| `firstCallingAccessNetInf` | `_informacao_rede_origem` | `tecnologia_celula_origem` | `no_tecnologia_celula_origem` | Transformação: `_extract_cell_info` → `split(';')[0]`. |
| `callingSubscriberIMEI` | `imei_origem` | Mesmo nome | `co_imei_origem` | Transformação: `translate(imei, '-', '')` (remove hífens). |
| `callingSubscriberIMSI` | `imsi_origem` | Mantida sem alteração | `co_imsi_origem` | Cópia. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| `firstCalledLocInfo` | `celula_destino_hex` | `celula_destino` | `co_cgi_destino` | Transformação: `_format_cell_id(celula_destino_hex, output_format='default')`. |
| `firstCalledLocInfo` | `celula_destino_hex` | Mantida sem alteração | `co_cgi_destino_hex` | Cópia. |
| `firstCalledAccessNetInf` | `_informacao_rede_destino` | `tecnologia_celula_destino` | `no_tecnologia_celula_destino` | Transformação: `_extract_cell_info` → `split(';')[0]`. |
| `calledSubscriberIMEI` | `imei_destino` | Mesmo nome | `co_imei_destino` | Transformação: `translate(imei, '-', '')` (remove hífens). |
| `calledSubscriberIMSI` | `imsi_destino` | Mantida sem alteração | `co_imsi_destino` | Cópia. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'smp_ericsson_volte_vivo'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| `source_filename`; caminho do arquivo | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: `coalesce(arquivo_origem, nome do arquivo decodificado)`. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `callModule` | `_tipo_chamada` | `tipo_chamada` | `no_tipo_chamada` | Transformação: `'1'` `msOriginating`, `'3'` `callForwarding`, `'4'` `msTerminating`; senão valor recebido → [CH]. |

### Regras específicas

- `try_element_at` usa base 1 e devolve `NULL` fora dos limites, independentemente de ANSI. Sem `;`, `_autenticacao` é nula.
- A entrada da UDF é o primeiro trecho. Depois da UDF, `numero_origem` volta a ser o texto completo de `callingPartyNumber`, inclusive `;verstat=...`. É esse texto que chega a `co_numero_origem_original`.
- Códigos de tipo e resultado fora dos mapeados preservam o valor recebido; não viram nulo.

### Funções auxiliares específicas

Não há função auxiliar exclusiva. O método usa `_concat_date_time`, `_extract_cell_info` (só a tecnologia, com `out_col_cell_id=None`) e `_format_cell_id` no formato `default`.

## 3.5 `transform_stfc_italtel_ngn_tim`

### Descrição

Layout Parquet `stfc_italtel_ngn_tim`, em [`transform_stfc_italtel_ngn_tim`](../src/teleutils/core/transformers/transformers.py#L1334). O método substitui espaços do tipo por `_`, compõe o início e aplica o pipeline. É o único fluxo com máscara própria para a referência: `data_hora` e `data_hora_fim` usam `dd/MM/yy HH:mm:ss`, e `data_hora_referencia` usa `yyyy-MM-dd HH:mm:ss`.

### Fluxo resumido

```text
Parquet Italtel → CDRParquetExtractor + metadados
→ tipo_chamada = regexp_replace(_tipo_chamada, ' ', '_')
→ _concat_date_time (sem _data_fim/_hora_fim → data_hora_fim derivada da duração)
→ _apply_standard_pipeline("dd/MM/yy HH:mm:ss", "yyyy-MM-dd HH:mm:ss") → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `network_call_reference_sequence_number` | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| `call_id_number_time` | `data_hora_referencia` | Mantida até o pipeline | `dh_referencia` | Transformação: [TS] com máscara própria `yyyy-MM-dd HH:mm:ss` → [CH]. |
| `starting_date_of_call`; `starting_time_of_call` | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `dd/MM/yy HH:mm:ss` → [CH]. |
| `starting_date_of_call`; `starting_time_of_call`; `duration_of_call_seconds` (sem campo direto de término) | `_data`, `_hora`, `duracao` | `data_hora_fim` criada nula [NUL] → derivada de `data_hora` e `duracao` normalizadas | `dh_fim_chamada` | Derivada: [NUL] → [FIM], ramo nulo: `data_hora` normalizada + `make_interval(secs=duracao)` → [CH]. Não há campo de término no layout; as fontes são as de `dh_chamada` e `qt_duracao_segundos`. |
| `duration_of_call_seconds` | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `calling_information_calling_number` | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `calling_information_calling_number` | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `calling_information_calling_number` | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `called_information_called_number` | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `called_information_called_number` | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `called_information_called_number` | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `call_final_status_information_final_status` | `resultado_chamada` | Mantida sem alteração | `de_resultado_chamada` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `trunking_group_identity_information_incoming_trunk_group_identity` | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `trunking_group_identity_information_outgoing_trunk_group_identity` | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `network_call_reference_switch_identity` | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_italtel_ngn_tim'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `type_of_call` | `_tipo_chamada` | `tipo_chamada` | `no_tipo_chamada` | Transformação: `regexp_replace(_tipo_chamada, ' ', '_')` → [CH]. |

### Funções auxiliares específicas

Não há. Usa a função comum `_concat_date_time`.

## 3.6 `transform_stfc_sigma_claro`

### Descrição

Layout Parquet `stfc_sigma_claro`, em [`transform_stfc_sigma_claro`](../src/teleutils/core/transformers/transformers.py#L2040). O contrato define `fill_char="-"`: na extração, os hífens finais de todas as colunas mapeadas são removidos, inclusive de `source_file` e `format`. O método compõe as datas com `concat_ws`, e não com `_concat_date_time`. A máscara é `ddMMyy HH:mm:ss`.

### Fluxo resumido

```text
Parquet Sigma → CDRParquetExtractor: regexp_replace('-+$', '') em todas as colunas
  (source_file → arquivo_origem; format → _tipo_cdr → tipo_cdr) + metadados
→ data_hora = concat_ws(' ', _data, _hora); data_hora_fim = concat_ws(' ', _data, _hora_fim)
→ _apply_standard_pipeline("ddMMyy HH:mm:ss") → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `a_sequence_number` | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `a_start_date`; `a_incoming_seizure_time` | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `concat_ws(' ', _data, _hora)` (ignora nulos) → [TS] `ddMMyy HH:mm:ss` → [CH]. |
| `a_start_date`; `a_call_release_time` | `_data`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `concat_ws(' ', _data, _hora_fim)`; nunca nulo, logo o ramo de duração de [FIM] não é usado; inválido → `MIN_SAFE_DATE` → [CH]. |
| `a_duration_seconds` | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `a_calling_party` | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `a_calling_party` | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `a_calling_party` | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `a_called_party` | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `a_called_party` | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `a_called_party` | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `a_call_class` | `resultado_chamada` | Mantida sem alteração | `de_resultado_chamada` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `a_incoming_route_name` | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `a_outgoing_route_name` | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `a_exchange_id` | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_sigma_claro'`. |
| `format` | `_tipo_cdr` → `tipo_cdr` (removida `_tipo_cdr`) | Mantida sem alteração | `no_tipo_cdr` | Cópia: [META] usa `_tipo_cdr` mesmo se nula; argumento e caminho ignorados. |
| `source_file`; caminho do arquivo | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: `coalesce(arquivo_origem, nome do arquivo decodificado)`. Na extração, sufixo `-+$` removido. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| Não aplicável | Não aplicável | `tipo_chamada` criada nula [NUL] | `no_tipo_chamada` | Sem origem: [NUL] → [CH] → `__NULL__`. |

### Regras específicas

`concat_ws` ignora nulos e, com todos os componentes nulos, produz `''`, e não `NULL` (confirmado em teste sintético). Por isso, `data_hora_fim` nunca é nula neste fluxo e nunca é derivada da duração. Uma hora ausente produz um texto só com a data, que não corresponde à máscara e vira `MIN_SAFE_DATE`.

### Funções auxiliares específicas

Não há.

## 3.7 `transform_stfc_huawei_ngn`

### Descrição

Layout CSV `stfc_huawei_ngn` (`sep=","`, sem cabeçalho, seleção por índice), em [`transform_stfc_huawei_ngn`](../src/teleutils/core/transformers/transformers.py#L1236). O método compõe início e término e rotula tipo e resultado. Códigos não previstos, inclusive nulos, viram `unknown`. A máscara é `ddMMyyyy HHmmss`.

### Fluxo resumido

```text
CSV ',' → CDRTextExtractor (14 campos por índice) + metadados
→ _concat_date_time (_data/_hora; _data_fim/_hora_fim)
→ tipo_chamada e resultado_chamada rotulados (fallback 'unknown')
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| campo 0 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| campo 3; campo 4 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `ddMMyyyy HHmmss` → [CH]. |
| campo 5; campo 6; se o término composto for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data_fim`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `_concat_date_time` com `_data_fim` + `_hora_fim` → [FIM] (`ddMMyyyy HHmmss`) → [CH]. |
| campo 7 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| campo 8 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 8 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 8 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| campo 9 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 9 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 9 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| campo 22 | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: `'00'` `caller party on-hook`, `'01'` `called party on-hook`, `'02'` `abnormal`; senão `unknown` (inclusive nulo) → [CH]. |
| campo 21 | `codigo_resposta_sip` | Mantida sem alteração | `co_resposta_sip` | Cópia. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| campo 17 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| campo 18 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| campo 1 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_huawei_ngn'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| campo 19 | `_tipo_chamada` | `tipo_chamada` | `no_tipo_chamada` | Transformação: `'01'` `intra_office`, `'02'` `incoming_office`, `'03'` `outgoing_office`, `'04'` `tandem`, `'05'` `new_service`; senão `unknown` → [CH]. |

### Funções auxiliares específicas

Não há. Usa `_concat_date_time`.

## 3.8 `transform_stfc_huawei_ngn_tim`

### Descrição

Layout CSV `stfc_huawei_ngn_tim` (`sep=";"`), em [`transform_stfc_huawei_ngn_tim`](../src/teleutils/core/transformers/transformers.py#L1298). Não há pré-processamento específico: o método aplica somente o pipeline comum, com a máscara `yyMMddHHmmss`. O catálogo não mapeia tipo nem resultado de chamada.

### Fluxo resumido

```text
CSV ';' → CDRTextExtractor (9 campos) + metadados → _apply_standard_pipeline("yyMMddHHmmss") → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| campo 18 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| campo 29 | `data_hora` | Mantida até o pipeline | `dh_chamada` | Transformação: [TS] `yyMMddHHmmss` → [CH]. |
| campo 30; se o término extraído for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `data_hora_fim` | Mantida até o pipeline | `dh_fim_chamada` | Transformação: [FIM] → [CH]. |
| campo 5 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| campo 10 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 10 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 10 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| campo 11 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 11 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 11 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| Não aplicável | Não aplicável | `resultado_chamada` criada nula [NUL] | `de_resultado_chamada` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| campo 6 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| campo 8 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| campo 17 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_huawei_ngn_tim'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| Não aplicável | Não aplicável | `tipo_chamada` criada nula [NUL] | `no_tipo_chamada` | Sem origem: [NUL] → [CH] → `__NULL__`. |

### Funções auxiliares específicas

Não há.

## 3.9 `transform_stfc_fcdr_vivo`

### Descrição

Layout CSV `stfc_fcdr_vivo` (`sep=";"`), em [`transform_stfc_fcdr_vivo`](../src/teleutils/core/transformers/transformers.py#L1371). O campo 1 é mapeado como `_tipo_cdr` e prevalece em `tipo_cdr`. O método compõe o início e rotula tipo e resultado. O catálogo não tem data nem hora de término. A máscara é `ddMMyy HHmmss`.

### Fluxo resumido

```text
CSV ';' → CDRTextExtractor (campo 1 → _tipo_cdr → tipo_cdr) + metadados
→ _concat_date_time (sem término → data_hora_fim derivada)
→ _resultado_chamada = abs(cast int) → rótulos; tipo E/S/T
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| campo 68 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| campo 28; campo 25 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `ddMMyy HHmmss` → [CH]. |
| campo 28; campo 25; campo 27 (sem campo direto de término) | `_data`, `_hora`, `duracao` | `data_hora_fim` criada nula [NUL] → derivada de `data_hora` e `duracao` normalizadas | `dh_fim_chamada` | Derivada: [NUL] → [FIM], ramo nulo: `data_hora` normalizada + `make_interval(secs=duracao)` → [CH]. Não há campo de término no layout; as fontes são as de `dh_chamada` e `qt_duracao_segundos`. |
| campo 27 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| campo 78 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 78 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 78 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| campo 22 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 22 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 22 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| campo 24 | `_resultado_chamada` | `_resultado_chamada` (inteiro absoluto) → `resultado_chamada` | `de_resultado_chamada` | Transformação: `abs(cast int)`; 0–7 rótulos individuais, 8–15 `Congestionamento interno`, 20–25 `Congestionamento (outros tipos)`; senão `NULL` → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| campo 33 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| campo 34 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| campo 0 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_fcdr_vivo'`. |
| campo 1 | `_tipo_cdr` → `tipo_cdr` (removida `_tipo_cdr`) | Mantida sem alteração | `no_tipo_cdr` | Cópia: [META] usa `_tipo_cdr` mesmo se nula; argumento e caminho ignorados. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| campo 2 | `_tipo_chamada` | `tipo_chamada` | `no_tipo_chamada` | Transformação: `E` `Entrada`, `S` `Saída`, `T` `Transporte`; senão `NULL` → [CH]. |

### Regras específicas

| `abs(cast int)` | `resultado_chamada` |
| :-- | :-- |
| 0 | `Desconexão prematura do assinante A` |
| 1 | `Normal` |
| 2 | `Linha ocupada` |
| 3 | `Número Mudado` |
| 4 | `Congestionamento interno` |
| 5 | `Assinante Livre, sem Tarifação` |
| 6 | `Assinante livre, com Dupla Desconexão` |
| 7 | `Número inexistente, nível vago` |
| 8–15 | `Congestionamento interno` |
| 20–25 | `Congestionamento (outros tipos)` |
| Demais ou nulo | `NULL` → `__NULL__` |

### Funções auxiliares específicas

Não há. Usa `_concat_date_time`.

## 3.10 `transform_stfc_7n_oi`

### Descrição

Layout de largura fixa `stfc_7n_oi`, lido com o leitor `text`, em [`transform_stfc_7n_oi`](../src/teleutils/core/transformers/transformers.py#L1559). Cada campo é recortado de `value`, perde os hífens finais (`fill_char="-"`) e passa por `trim`. Só ficam as linhas com `_tipo_registro == "<"`. O método compõe o início e rotula o resultado. Não há tipo de chamada nem término. A máscara é `ddMMyyyy HHmmss`.

### Fluxo resumido

```text
Texto → value → substring + regexp_replace('-+$') + trim (11 campos) + metadados
→ filtro _tipo_registro == '<' → _concat_date_time → resultado_chamada rotulado
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `value`: posição 2, largura 32 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `value`: posição 194, largura 8; `value`: posição 202, largura 6 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `ddMMyyyy HHmmss` → [CH]. |
| `value`: posição 194, largura 8; `value`: posição 202, largura 6; `value`: posição 208, largura 6 (sem campo direto de término) | `_data`, `_hora`, `duracao` | `data_hora_fim` criada nula [NUL] → derivada de `data_hora` e `duracao` normalizadas | `dh_fim_chamada` | Derivada: [NUL] → [FIM], ramo nulo: `data_hora` normalizada + `make_interval(secs=duracao)` → [CH]. Não há campo de término no layout; as fontes são as de `dh_chamada` e `qt_duracao_segundos`. |
| `value`: posição 208, largura 6 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `value`: posição 34, largura 16 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 34, largura 16 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 34, largura 16 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 85, largura 30 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 85, largura 30 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 85, largura 30 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 247, largura 2 | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: `'10'` `Chamada completada`, `'31'` `Não responde`, `'32'` `linha ocupada`, `'44'` `Congestionamento`, `'48'` `Falha`, `'50'`–`'53'` `Outros`, `'99'` `Não identificado`; senão `NULL` → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `value`: posição 222, largura 8 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `value`: posição 235, largura 8 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `value`: posição 255, largura 4 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_7n_oi'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| Não aplicável | Não aplicável | `tipo_chamada` criada nula [NUL] | `no_tipo_chamada` | Sem origem: [NUL] → [CH] → `__NULL__`. |

### Funções auxiliares específicas

Não há. Usa `_concat_date_time`.

## 3.11 `transform_stfc_tropico_oi`

### Descrição

Layout de largura fixa `stfc_tropico_oi` (leitor `text`, `fill_char="-"`, filtro `_tipo_registro == "#"`), em [`transform_stfc_tropico_oi`](../src/teleutils/core/transformers/transformers.py#L1459). O método compõe o início, converte `_resultado_chamada` com `abs(_cast_as_int)` e `_tipo_chamada` com `_cast_as_int` (padrão nulo) e rotula tipo e resultado. A máscara é `ddMMyy HHmmss`.

### Fluxo resumido

```text
Texto → value → recortes (12 campos) + metadados → filtro '#'
→ _concat_date_time → _resultado_chamada = abs(_cast_as_int); _tipo_chamada = _cast_as_int (nulo se inválido) → rótulos; tipo 0/1/2
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `value`: posição 9, largura 25 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `value`: posição 147, largura 6; `value`: posição 153, largura 6 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `ddMMyy HHmmss` → [CH]. |
| `value`: posição 147, largura 6; `value`: posição 153, largura 6; `value`: posição 159, largura 6 (sem campo direto de término) | `_data`, `_hora`, `duracao` | `data_hora_fim` criada nula [NUL] → derivada de `data_hora` e `duracao` normalizadas | `dh_fim_chamada` | Derivada: [NUL] → [FIM], ramo nulo: `data_hora` normalizada + `make_interval(secs=duracao)` → [CH]. Não há campo de término no layout; as fontes são as de `dh_chamada` e `qt_duracao_segundos`. |
| `value`: posição 159, largura 6 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `value`: posição 45, largura 16 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 45, largura 16 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 45, largura 16 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 79, largura 18 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 79, largura 18 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 79, largura 18 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 142, largura 3 | `_resultado_chamada` | `_resultado_chamada` (inteiro absoluto) → `resultado_chamada` | `de_resultado_chamada` | Transformação: `abs(_cast_as_int)` (texto não numérico ou nulo → `0`) comparado a literais inteiros `10`…`56`; senão `NULL` → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `value`: posição 191, largura 7 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `value`: posição 205, largura 7 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `value`: posição 175, largura 4 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_tropico_oi'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `value`: posição 173, largura 1 | `_tipo_chamada` | `_tipo_chamada` (inteiro ou nulo, via `_cast_as_int`) → `tipo_chamada` | `no_tipo_chamada` | Transformação: `_cast_as_int` com padrão nulo; comparação com inteiros `0` `Interna`, `1` `Saída`, `2` `Entrada`; senão `NULL` → [CH]. |

### Regras específicas

| Resultado | Rótulo |
| :-- | :-- |
| 10 / 20 | `Chamada completada com tarifação` / `Chamada completada sem tarifação` |
| 31 / 32 | `Não responde` / `linha ocupada` |
| 43, 44 | `Congestionamento a frente` |
| 48, 49 | `Falha tecnica` |
| 50 / 51 / 52 / 53 | `Desistencia pela origem` / `Assinante com Defeito ou Fora de Serviço` / `Acesso Barrado ou chamada rejeitada` / `Evento não especificado` |
| 54 / 55 / 56 | `Assinante com número mudado` / `Chamada não tarifada, sem o sinal de atendimento` / `Acesso inesistente ou número vago` |
| Demais ou nulo | `NULL` → `__NULL__` |

`_resultado_chamada` e `_tipo_chamada` são convertidos para inteiro por `_cast_as_int` (`try_cast`) antes das comparações com literais inteiros; não há mais coerção implícita string × inteiro (seção 8). Um `_resultado_chamada` nulo ou não numérico vira `0` e resulta em `NULL` em `resultado_chamada`; um `_tipo_chamada` nulo ou não numérico permanece nulo.

### Funções auxiliares específicas

Não há. Usa `_concat_date_time`.

## 3.12 `transform_stfc_axe_claro`

### Descrição

Layout de largura fixa `stfc_axe_claro`, em [`transform_stfc_axe_claro`](../src/teleutils/core/transformers/transformers.py#L1614). A coluna `value` vem do leitor **CSV**, com `schema="value string"` e `sep=None`, o que equivale ao delimitador padrão `,`. Cada recorte passa por `substring`, `regexp_replace("-+$", "")` (`fill_char="-"`) e `trim`. Início e término usam a mesma `_data`. A máscara é `yyMMdd HHmmss`.

### Fluxo resumido

```text
CSV (value) → substring + regexp_replace("-+$") + trim (12 campos) + metadados
→ _concat_date_time(stop_date="_data", stop_time="_hora_fim")
→ tipo_chamada por código; resultado_chamada = _cast_as_int (sem abs; inválido → 0) → rótulos (fallback 'Desconexão Prematura')
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `value`: posição 142, largura 8 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `value`: posição 80, largura 6; `value`: posição 62, largura 6 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `yyMMdd HHmmss` → [CH]. |
| `value`: posição 80, largura 6; `value`: posição 68, largura 6; se o término composto for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `_concat_date_time` com `_data` + `_hora_fim` → [FIM] (`yyMMdd HHmmss`) → [CH]. |
| `value`: posição 74, largura 6 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `value`: posição 15, largura 18 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 15, largura 18 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 15, largura 18 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 36, largura 24 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 36, largura 24 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 36, largura 24 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 60, largura 2 | `_resultado_chamada` | `_resultado_chamada` (inteiro) → `resultado_chamada` | `de_resultado_chamada` | Transformação: `_cast_as_int` (`try_cast`, padrão `0`, sem `abs`); 1–8 e 20/21/24/26–29 rótulos; 4, 9–19, 22–23, 25, 30–99 `Reserva`; senão (inclusive nulo) `Desconexão Prematura`. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `value`: posição 92, largura 4 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `value`: posição 103, largura 4 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `value`: posição 2, largura 8 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_axe_claro'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `value`: posição 13, largura 2 | `_tipo_chamada` | `tipo_chamada` | `no_tipo_chamada` | Transformação: `'01'`–`'09'`, `'0A'`, `'0B'` → rótulos (seção 3.12); senão `NULL` → [CH]. |

### Regras específicas

| `_tipo_chamada` | `tipo_chamada` |
| :-- | :-- |
| `01` / `02` | `POTS_efetiva` / `POTS_inefetiva` |
| `03` / `04` | `RDSI_efetiva` / `RDSI_inefetiva` |
| `05` / `06` | `redirecionada_efetiva` / `redirecionada_inefetiva` |
| `07` / `08` / `09` | `Procedimento_de_assinante` / `Evento_não_relativo_a_chamada` / `Comando_de_serviço_de_assinante` |
| `0A` / `0B` | `RDSI_E_efetiva` / `RDSI_E_inefetiva` |
| Demais ou nulo | `NULL` → `__NULL__` |

| `_cast_as_int` | `resultado_chamada` |
| :-- | :-- |
| 1, 5 | `Assinante Livre com Tarifação` |
| 2 / 3 | `Assinante Ocupado` / `Assinante com Número Mudado` |
| 6 | `Assinante Livre Com Tarifação Retenção Ass. B` |
| 7 / 8 | `Número inexistente` / `Número com defeito` |
| 20 / 21 | `Temporização na Entrada  ( CO0 )` / `Falha  de Sinalização na Entrada  ( CO0 )` |
| 24 | `Congestionamento no Destino ( CO2 )` |
| 26 / 27 | `Congestionamento Interno   ( CO1 )` / `Falha Interna na Central   ( CO1 )` |
| 28 / 29 | `Temporização na Saída   ( CO3 )` / `Falha de Sinalização na Saída ( CO3 )` |
| 4, 9–19, 22–23, 25, 30–99 | `Reserva` |
| Demais, inclusive nulo e não numérico (convertidos para `0`) | `Desconexão Prematura` |

Os rótulos preservam os espaços múltiplos do código.

### Funções auxiliares específicas

Não há. Usa `_concat_date_time`.

## 3.13 `transform_stfc_pcl_claro`

### Descrição

Layout de largura fixa `stfc_pcl_claro`, com a mesma leitura CSV de `value` do AXE, em [`transform_stfc_pcl_claro`](../src/teleutils/core/transformers/transformers.py#L1743). O método compõe o início, copia o tipo como string e rotula somente o resultado `"3"`. O catálogo comenta que `referencia_sip` é o identificador Nokia e `referencia`, o Ericsson. A máscara é `yyyyMMdd HHmmss`.

### Fluxo resumido

```text
CSV (value) → substring + trim (13 campos) + metadados
→ _concat_date_time (sem término) → tipo_chamada = cast string; resultado '3' → rótulo
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `value`: posição 519, largura 10 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| `value`: posição 499, largura 10 | `referencia_sip` | Mantida sem alteração | `co_referencia_sip` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `value`: posição 90, largura 8; `value`: posição 98, largura 6 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `yyyyMMdd HHmmss` → [CH]. |
| `value`: posição 90, largura 8; `value`: posição 98, largura 6; `value`: posição 110, largura 6 (sem campo direto de término) | `_data`, `_hora`, `duracao` | `data_hora_fim` criada nula [NUL] → derivada de `data_hora` e `duracao` normalizadas | `dh_fim_chamada` | Derivada: [NUL] → [FIM], ramo nulo: `data_hora` normalizada + `make_interval(secs=duracao)` → [CH]. Não há campo de término no layout; as fontes são as de `dh_chamada` e `qt_duracao_segundos`. |
| `value`: posição 110, largura 6 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `value`: posição 116, largura 22 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 116, largura 22 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 116, largura 22 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 138, largura 28 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `value`: posição 138, largura 28 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `value`: posição 138, largura 28 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `value`: posição 550, largura 1 | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: `'3'` → `b-AnswerHasBeenReceived`; senão `NULL` → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `value`: posição 297, largura 8 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `value`: posição 313, largura 8 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `value`: posição 24, largura 8 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_pcl_claro'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `value`: posição 32, largura 2 | `_tipo_chamada` | `tipo_chamada` | `no_tipo_chamada` | Cópia com `cast string` (códigos sem rótulo) → [CH]. |

### Funções auxiliares específicas

Não há. `tecnologia_fornecedor` (posição 5, largura 3) é extraída, mas descartada em [SEL].

## 3.14 `transform_stfc_tropico_lega_claro`

### Descrição

Alias de `transform_stfc_tropico_claro` ([código](../src/teleutils/core/transformers/transformers.py#L1784)), aplicado ao CSV `stfc_tropico_lega_claro` (`sep=","`). O método compõe início e término, atribui `tandem` a todos os registros e rotula o resultado por comparação de strings com zeros à esquerda. A máscara é `ddMMyyyy HHmmss`.

### Fluxo resumido

```text
CSV ',' → CDRTextExtractor (13 campos; rotas nos campos 17/18; referência no 42) + metadados
→ _concat_date_time → tipo_chamada = 'tandem' → resultado_chamada rotulado (fallback 'unknown')
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| campo 42 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| campo 3; campo 4 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `ddMMyyyy HHmmss` → [CH]. |
| campo 5; campo 6; se o término composto for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data_fim`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `_concat_date_time` com `_data_fim` + `_hora_fim` → [FIM] (`ddMMyyyy HHmmss`) → [CH]. |
| campo 7 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| campo 8 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 8 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 8 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| campo 9 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 9 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 9 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| campo 2 | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: comparação de strings com zeros à esquerda (`'003'`…`'202'`, seção 3.14); senão `unknown` (inclusive nulo). |
| campo 25 | `codigo_resposta_sip` | Mantida sem alteração | `co_resposta_sip` | Cópia. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| campo 17 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| campo 18 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| campo 1 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_tropico_lega_claro'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| Não aplicável | Não aplicável | `tipo_chamada` | `no_tipo_chamada` | Valor constante: `lit('tandem')` para todos os registros. |

### Regras específicas (compartilhadas com LEGB)

| `_resultado_chamada` | `resultado_chamada` |
| :-- | :-- |
| `003`, `006` | `chamada com atendimento e desligamento lado A ou B` |
| `013` / `014` / `015` / `016` | `assinante B não atendeu` / `assinante B ocupado` / `número mudado` / `assinante B fora de serviço` |
| `017` / `018` / `019` / `020` | `unknown destination` / `denied acess` / `route failure` / `congestion` |
| `021` / `022` / `023` / `024` | `tecnical fail` / `dest congestion` / `signal` / `controller restart` |
| `025` / `026` / `027` / `028` | `application intervation` / `calling party idle timeout` / `calling party abandon` / `internal error` |
| `029` / `030` / `031` / `032` / `033` | `unmapped event` / `error application intervation` / `demais causas` / `normal disconnection` / `erro atuação aplicação` |
| `102`, `104` | `chamada que não atingiu a fase de conversação` |
| `201`, `202` | `fatia da chamada` |
| Demais ou nulo | `unknown` |

### Funções auxiliares específicas

Não há. Usa `_concat_date_time`.

## 3.15 `transform_stfc_tropico_legb_claro`

### Descrição

O mesmo método de 3.14, aplicado ao CSV `stfc_tropico_legb_claro`. O catálogo difere do LEGA apenas nas posições das rotas (campos 14 e 15) e da referência (campo 45). As regras de tipo e resultado são idênticas.

### Fluxo resumido

```text
CSV ',' → CDRTextExtractor (rotas nos campos 14/15; referência no 45) + metadados
→ mesmas etapas de 3.14 → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| campo 45 | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| campo 3; campo 4 | `_data`, `_hora` | `data_hora` (texto) → timestamp | `dh_chamada` | Transformação: `_concat_date_time` (`_build_composite_column` com espaço; componente nulo/branco → `NULL`) → [TS] `ddMMyyyy HHmmss` → [CH]. |
| campo 5; campo 6; se o término composto for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data_fim`, `_hora_fim` | `data_hora_fim` (texto) → timestamp | `dh_fim_chamada` | Transformação: `_concat_date_time` com `_data_fim` + `_hora_fim` → [FIM] (`ddMMyyyy HHmmss`) → [CH]. |
| campo 7 | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| campo 8 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 8 | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 8 | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| campo 9 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| campo 9 | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| campo 9 | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| campo 2 | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: comparação de strings com zeros à esquerda (`'003'`…`'202'`, seção 3.14); senão `unknown` (inclusive nulo). |
| campo 25 | `codigo_resposta_sip` | Mantida sem alteração | `co_resposta_sip` | Cópia. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| campo 14 | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| campo 15 | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| campo 1 | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_tropico_legb_claro'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| Não aplicável | Não aplicável | `tipo_chamada` | `no_tipo_chamada` | Valor constante: `lit('tandem')` para todos os registros. |

### Funções auxiliares específicas

Não há. As mesmas de 3.14.

## 3.16 `transform_stfc_pit_claro`

### Descrição

Layout CSV `stfc_pit_claro`, lido com `stfc_pit_claro_schema` (110 campos string) e filtrado por `_tipo_registro == "5"`, em [`transform_stfc_pit_claro`](../src/teleutils/core/transformers/transformers.py#L1884). O método recorta os timestamps em 14 caracteres e deriva o sentido da chamada pela prestadora de origem. `causeforterm` é copiado como resultado, sem rótulo. A máscara é `yyyyMMddHHmmss`.

### Fluxo resumido

```text
CSV ',' + StructType → CDRTextExtractor (12 campos) + metadados → filtro recordtype == '5'
→ data_hora/data_hora_fim = substring(..., 1, 14)
→ tipo_chamada: BRAEBT → Originating; senão Terminating
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `networkcallreference` (campo 42) | `referencia` | Mantida sem alteração | `co_referencia` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| Não aplicável | Não aplicável | `data_hora_referencia` criada nula [NUL] | `dh_referencia` | Sem origem: [NUL] → [TS] com nulo → `MIN_SAFE_DATE`; [CH] mantém. |
| `setuptime` (campo 43) | `_data_hora` | `data_hora` (14 caracteres) | `dh_chamada` | Transformação: `substring(_data_hora, 1, 14)` → [TS] `yyyyMMddHHmmss` → [CH]. |
| `releasetime` (campo 9); se o término recortado for nulo, fontes de `dh_chamada` e `qt_duracao_segundos` | `_data_hora_fim` | `data_hora_fim` (14 caracteres) | `dh_fim_chamada` | Transformação: `substring(_data_hora_fim, 1, 14)` → [FIM] → [CH]. |
| `callduration` (campo 10) | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `callingnumber` (campo 4) | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `callingnumber` (campo 4) | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `callingnumber` (campo 4) | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `callednumber` (campo 5) | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `callednumber` (campo 5) | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `callednumber` (campo 5) | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `causeforterm` (campo 11) | `resultado_chamada` | Mantida sem alteração | `de_resultado_chamada` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `mscincomingroute` (campo 2) | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `mscoutgoingroute` (campo 3) | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `recordingentity` (campo 1) | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_pit_claro'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `originatingoperator` (campo 108) | `_prestadora_origem` | `tipo_chamada` | `no_tipo_chamada` | Transformação: `_prestadora_origem == 'BRAEBT'` → `Originating`; senão (inclusive nulo) `Terminating`. |

### Funções auxiliares específicas

Não há. O schema posicional [`stfc_pit_claro_schema`](#stfc_pit_claro_schema-e-stfc_ss8bf_claro_schema) é específico deste fluxo.

## 3.17 `transform_stfc_ss8bf_claro`

### Descrição

Layout CSV `stfc_ss8bf_claro`, lido com `stfc_ss8bf_claro_schema` (222 campos string) e filtrado por `_data_hora` não nula, em [`transform_stfc_ss8bf_claro`](../src/teleutils/core/transformers/transformers.py#L1929). O método recorta a referência e os timestamps de `record_id` e `start_time`, rotula o resultado e classifica o sentido da chamada por identificadores e encaminhamento. Não há término. A máscara é `yyyy-MM-dd'T'HH:mm:ss`.

### Fluxo resumido

```text
CSV ',' + StructType → CDRTextExtractor (12 campos) + metadados → filtro _data_hora is not null
→ data_hora = substring(_data_hora, 1, 19); data_hora_referencia = substring(_referencia, 1, 19)
→ referencia = substring(_referencia, 52, 8)
→ resultado_chamada '0'–'9' → rótulos; tipo_chamada por 900/901/902/903 + encaminhamento
→ pipeline comum → _write_parquet
```

### Tabela de mapeamento

| Colunas Originais | Colunas Extraídas | Coluna Intermediária | Coluna Final | Operações e condições |
| :-- | :-- | :-- | :-- | :-- |
| `record_id` (campo 5) | `_referencia` | `referencia` | `co_referencia` | Transformação: `substring(_referencia, 52, 8)` → [CH]. |
| Não aplicável | Não aplicável | `referencia_sip` criada nula [NUL] | `co_referencia_sip` | Sem origem: [NUL] → [CH] → `__NULL__`. |
| `record_id` (campo 5) | `_referencia` | `data_hora_referencia` (19 caracteres) | `dh_referencia` | Transformação: `substring(_referencia, 1, 19)` → [TS] `yyyy-MM-dd'T'HH:mm:ss` → [CH]. |
| `start_time` (campo 2) | `_data_hora` | `data_hora` (19 caracteres) | `dh_chamada` | Transformação: `substring(_data_hora, 1, 19)` → [TS] `yyyy-MM-dd'T'HH:mm:ss` → [CH]. Linhas com `_data_hora` nula removidas na extração. |
| `start_time` (campo 2); `duration_of_call` (campo 3) (sem campo direto de término) | `_data_hora`, `duracao` | `data_hora_fim` criada nula [NUL] → derivada de `data_hora` e `duracao` normalizadas | `dh_fim_chamada` | Derivada: [NUL] → [FIM], ramo nulo: `data_hora` normalizada + `make_interval(secs=duracao)` → [CH]. Não há campo de término no layout; as fontes são as de `dh_chamada` e `qt_duracao_segundos`. |
| `duration_of_call` (campo 3) | `duracao` | Mantida sem alteração | `qt_duracao_segundos` | Cópia → [DUR] → [CH]. |
| `originating_number_calling_party` (campo 11) | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `numero_origem_extraido` | `co_numero_origem` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `originating_number_calling_party` (campo 11) | `numero_origem` | `numero_origem` → `_extracao_numero_origem` (struct) → `sucesso_extracao_origem` | `ic_numero_origem_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `originating_number_calling_party` (campo 11) | `numero_origem` | `numero_origem` (mesmo valor entregue à UDF) | `co_numero_origem_original` | Cópia; sem restauração → [CH]. |
| `terminating_number_called_party` (campo 10) | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `numero_destino_extraido` | `co_numero_destino` | Transformação: Cópia → [UDF] campo `numero_extraido` → [CH]. |
| `terminating_number_called_party` (campo 10) | `numero_destino` | `numero_destino` → `_extracao_numero_destino` (struct) → `sucesso_extracao_destino` | `ic_numero_destino_valido` | Transformação: Cópia → [UDF] campo `extracao_sucesso`. |
| `terminating_number_called_party` (campo 10) | `numero_destino` | `numero_destino` (mesmo valor entregue à UDF) | `co_numero_destino_original` | Cópia; sem restauração → [CH]. |
| `attempt_indicator` (campo 17) | `_resultado_chamada` | `resultado_chamada` | `de_resultado_chamada` | Transformação: `'0'`–`'9'` → rótulos `Call was completed`/`Call was not completed due to ...`; senão `NULL` → [CH]. |
| Não aplicável | Não aplicável | `codigo_resposta_sip` criada nula [NUL] | `co_resposta_sip` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `_autenticacao` inexistente | `no_autenticacao` | Sem origem: [AUT] sem `_autenticacao` → `lit(None)` string → `NULL`. |
| Argumento `operator` ou caminho do arquivo | `prestadora` | Mantida sem alteração | `no_prestadora_cdr` | [META]: argumento não vazio; senão segmento `-4` do caminho decodificado. |
| `ingress_sip_endpoint_address` (campo 125) | `rota_entrada` | Mantida sem alteração | `co_rota_entrada` | Cópia → [CH]. |
| `egress_sip_endpoint_address` (campo 126) | `rota_saida` | Mantida sem alteração | `co_rota_saida` | Cópia → [CH]. |
| `switch_id` (campo 4) | `bilhetador` | Mantida sem alteração | `co_bilhetador` | Cópia → [CH]. |
| Não aplicável | Não aplicável | `celula_origem` criada nula [NUL] | `co_cgi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_origem_hex` criada nula [NUL] | `co_cgi_origem_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_origem` criada nula [NUL] | `no_tecnologia_celula_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_origem` criada nula [NUL] | `co_imei_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_origem` criada nula [NUL] | `co_imsi_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_origem` criada nula [NUL] | `ed_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_origem` criada nula [NUL] | `nu_porta_ip_origem` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino` criada nula [NUL] | `co_cgi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `celula_destino_hex` criada nula [NUL] | `co_cgi_destino_hex` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `tecnologia_celula_destino` criada nula [NUL] | `no_tecnologia_celula_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imei_destino` criada nula [NUL] | `co_imei_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `imsi_destino` criada nula [NUL] | `co_imsi_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `ip_destino` criada nula [NUL] | `ed_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `porta_ip_destino` criada nula [NUL] | `nu_porta_ip_destino` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | Não aplicável | `agente_usuario` criada nula [NUL] | `de_agente_usuario` | Sem origem: [NUL] → `NULL`. |
| Não aplicável | `esquema` | Mantida sem alteração | `co_esquema_extracao` | Constante por chamada: [META] `lit(cdr_schema)` = `'stfc_ss8bf_claro'`. |
| Argumento `cdr_type` ou caminho do arquivo | `tipo_cdr` | Mantida sem alteração | `no_tipo_cdr` | [META]: argumento não vazio; senão segmento `-2` do caminho decodificado. |
| Caminho de origem conforme [META] | `arquivo_origem` | Mantida sem alteração | `no_arquivo_origem` | [META]: último segmento do caminho, `url_decode` com `+` literal preservado. |
| Derivada de `arquivo_origem` e `data_hora` | Não aplicável | `data_referencia_arquivo` (date) | `dt_referencia_arquivo_origem` | Transformação/agregação: [REF]. |
| `originating_party_identifier` (campo 39); `terminating_party_identifier` (campo 40); `forwarded_from_dn` (campo 64) | `_identificador_origem`, `_identificador_destino`, `_numero_encaminhado` | `tipo_chamada` | `no_tipo_chamada` | Transformação: origem `900` → `Originating`; `901` + destino `902`/`903` + encaminhamento não nulo → `Forwarding`; `901`+`902` sem encaminhamento → `Terminating`; `901`+`903` sem encaminhamento → `Transit`; senão `Unknown`. |

### Regras específicas

| `_resultado_chamada` | `resultado_chamada` |
| :-- | :-- |
| `0` | `Call was completed` |
| `1` … `9` | `Call was not completed due to ` seguido de: `called party busy`, `invalid dialed number`, `lack of available lines/trunks to complete the call`, `calling party aborting the call prior to answer`, `called party not answering the call`, `a network problem`, `unknown reasons`, `no subscriber account`, `unauthorized subscriber` |
| Demais ou nulo | `NULL` → `__NULL__` |

O teste de encaminhamento verifica apenas `isNotNull`, então uma string vazia contaria como encaminhamento. Em teste sintético com as opções do extrator, porém, o leitor CSV entregou como `NULL` os campos vazios, os campos `""` e os campos só com espaços. O número de destino não é substituído.

### Funções auxiliares específicas

Não há. O schema posicional `stfc_ss8bf_claro_schema` é específico deste fluxo.


# 4. Múltiplos caminhos e detalhamento por coluna final

Esta seção detalha cada coluna final em todos os fluxos. Quando há origens diferentes, cada caminho é descrito separadamente. Os códigos [..] seguem a legenda da seção 2.1. As posições exatas de cada fluxo estão nas tabelas da seção 3.

### `co_referencia`

**Origem:** campo de referência de cada layout. No SS8BF, é o trecho de `record_id`.

**Colunas extraídas:** `referencia`, em 16 fluxos; `_referencia`, no SS8BF.

**Coluna intermediária:** `referencia`.

**Linhagem:**

```text
Fluxo geral: coluna/campo de referência → extração (alias) → referencia → [CH] → [SEL] → co_referencia
SS8BF:       record_id → _referencia → substring(52, 8) → referencia → [CH] → [SEL] → co_referencia
```

**Transformações realizadas:**

1. Cópia em 16 fluxos. No SS8BF, `substring(_referencia, 52, 8)`.
2. [CH]: `cast string` + `coalesce(__NULL__)`.
3. [SEL]: `cast string` + renomeação.

**Operações identificadas:** `alias`, `substring`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_fill_primary_key_columns`, `_select_transformed_columns`.

**Tratamentos adicionais:** é componente da chave primária.

### `co_referencia_sip`

**Origem:** `iMS-Charging-Identifier` (Huawei VoLTE TIM), `imsChargingIdentifier` (Ericsson VoLTE Vivo) e posição 499 com largura 10 (PCL Claro). Os demais fluxos não têm origem.

**Colunas extraídas:** `referencia_sip`.

**Coluna intermediária:** `referencia_sip`.

**Linhagem:**

```text
Fluxo A (Huawei TIM, Vivo VoLTE, PCL): origem → referencia_sip → [CH] → [SEL] → co_referencia_sip
Fluxo B (demais 14): [NUL] → NULL → [CH] → '__NULL__' → [SEL] → co_referencia_sip
```

**Transformações realizadas:** cópia; [CH]; [SEL].

**Operações identificadas:** `alias`, `lit(None)`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_fill_missing_columns`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** é componente da chave primária.

### `dh_referencia`

**Origem:** `call_reference_time` (Nokia), `call_id_number_time` (Italtel) e `record_id` (SS8BF). Os demais fluxos não têm origem.

**Colunas extraídas:** `data_hora_referencia` (Nokia e Italtel) e `_referencia` (SS8BF).

**Coluna intermediária:** `data_hora_referencia`.

**Linhagem:**

```text
Nokia:   call_reference_time → data_hora_referencia → [TS] 'dd/MM/yyyy HH:mm:ss' → [CH] → [SEL]
Italtel: call_id_number_time → data_hora_referencia → [TS] 'yyyy-MM-dd HH:mm:ss' (máscara própria) → [CH] → [SEL]
SS8BF:   record_id → _referencia → substring(1, 19) → data_hora_referencia → [TS] "yyyy-MM-dd'T'HH:mm:ss" → [CH] → [SEL]
Demais:  [NUL] → [TS] sobre nulo → MIN_SAFE_DATE → [CH] → [SEL]
```

**Transformações realizadas:** parsing com `try_to_timestamp`, limite inferior com `greatest` e cast `timestamp_ntz`.

**Operações identificadas:** `substring`, `try_to_timestamp`, `greatest`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_format_date_time`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** nos fluxos sem origem, o valor final é `1901-01-01 00:00:00`, e não `NULL`. No Nokia, a mesma coluna bruta também é a alternativa de `data_hora`.

### `dh_chamada`

**Origem:** sempre há origem. A forma de obter o início varia por fluxo:

| Caminho | Fluxos | Construção de `data_hora` | Máscara |
| :-- | :-- | :-- | :-- |
| Composição `_data` + `_hora` com `_concat_date_time` | Ericsson GSM, Vivo VoLTE, Italtel, Huawei NGN, FCDR, 7N, Trópico Oi, AXE, PCL, LEGA, LEGB | `_build_composite_column(' ')`; componente nulo ou em branco gera `NULL` | Do fluxo |
| Composição com `concat_ws` | Sigma | Ignora nulos; com tudo nulo, gera `''` | `ddMMyy HH:mm:ss` |
| Escolha | Nokia | `coalesce(data_hora_alocacao_canal, data_hora_referencia)` | `dd/MM/yyyy HH:mm:ss` |
| Truncamento | Huawei VoLTE TIM | `left(data_hora, 19)` | `yyyy-MM-dd HH:mm:ss` |
| Recorte | PIT (14 caracteres de `setuptime`), SS8BF (19 caracteres de `start_time`) | `substring` | `yyyyMMddHHmmss` / `yyyy-MM-dd'T'HH:mm:ss` |
| Cópia | Huawei NGN TIM (campo 29) | Nenhuma | `yyMMddHHmmss` |

**Colunas extraídas:** `_data`, `_hora`, `data_hora`, `data_hora_alocacao_canal`, `data_hora_referencia` e `_data_hora`, conforme o fluxo.

**Coluna intermediária:** `data_hora`, primeiro em texto e depois em timestamp.

**Linhagem:**

```text
origem(ns) → extração → construção do fluxo → data_hora (texto) → [TS] → data_hora (timestamp) → [CH] → [SEL] → dh_chamada
```

**Transformações realizadas:** composição, escolha, truncamento ou recorte; parsing; limite inferior; cast.

**Operações identificadas:** `concat_ws`, `when`, `coalesce`, `left`, `substring`, `try_to_timestamp`, `greatest`.

**Funções auxiliares utilizadas:** `_concat_date_time`, `_build_composite_column`, `_concat_or_null`, `_null_if_blank`, `_format_date_time`.

**Tratamentos adicionais:** valor inválido, nulo ou anterior a 1901 resulta em `MIN_SAFE_DATE`. `data_hora` também alimenta `dh_fim_chamada`, no ramo derivado, e `dt_referencia_arquivo_origem`.

### `dh_fim_chamada`

**Origem:** depende do fluxo:

| Caminho | Fluxos | Construção de `data_hora_fim` |
| :-- | :-- | :-- |
| Data de início + hora de término | Ericsson GSM, Vivo VoLTE, AXE (`_concat_date_time` com `stop_date="_data"`) e Sigma (`concat_ws`) | Composição |
| Data e hora de término | Huawei NGN, LEGA, LEGB | `_concat_date_time` com `_data_fim` + `_hora_fim` |
| Escolha | Nokia | `charging_end_time`; em `UCA` (`tipo_chamada`, de `record_type`), `coalesce(release_time, charging_end_time)` |
| Truncamento ou recorte | Huawei VoLTE TIM (`left` 19) e PIT (`substring` 14 de `releasetime`) | Recorte |
| Cópia | Huawei NGN TIM (campo 30) | Nenhuma |
| Sem campo direto de término | Italtel, FCDR, 7N, Trópico Oi, PCL, SS8BF | `[NUL]`; o valor final é derivado das fontes de `dh_chamada` e `qt_duracao_segundos` |

**Colunas extraídas:** `_data`, `_hora_fim`, `_data_fim`, `data_hora_fim`, `data_hora_desconexao` e `_data_hora_fim`, conforme o fluxo.

**Coluna intermediária:** `data_hora_fim`.

**Linhagem:**

```text
Com valor não nulo: origem → data_hora_fim (texto) → [TS] com a máscara de data_hora → [CH] → [SEL]
Com valor nulo (sem campo ou composição nula): data_hora normalizada + make_interval(secs=duracao) → [CH] → [SEL]
```

**Transformações realizadas:** composição, escolha ou recorte; parsing condicional; soma de intervalo.

**Operações identificadas:** `when`, `isNotNull`, `otherwise`, `make_interval`, `try_to_timestamp`, `greatest`.

**Funções auxiliares utilizadas:** `_concat_date_time`, `_format_date_time`.

**Tratamentos adicionais:**

- Um término não nulo, mas inválido, vira `MIN_SAFE_DATE`, sem recorrer à duração.
- No Sigma, o término nunca é nulo, então o ramo derivado não ocorre.
- Nos fluxos que usam a data de início, uma chamada que atravessa a meia-noite pode resultar em término anterior ao início. A ocorrência depende dos dados.

### `qt_duracao_segundos`

**Origem:** campo de duração de cada layout. No Nokia, oito campos de duração.

**Colunas extraídas:** `duracao`; no Nokia, `_duracao_*`.

**Coluna intermediária:** `duracao`.

**Linhagem:**

```text
Ericsson GSM: chargeableDuration (HH:mm:ss) → substring/cast/soma → duracao → [DUR] → [CH] → [SEL]
Nokia:        _duracao_* ('FFFFFF' → NULL) → coalesce na ordem do DataFrame → duracao → [DUR] → [CH] → [SEL]
Demais:       campo de duração → duracao → [DUR] → [CH] → [SEL]
```

**Transformações realizadas:** conversão `HH:mm:ss` (Ericsson GSM); seleção do primeiro valor não nulo (Nokia); `_cast_as_int` (`try_cast` com `coalesce 0`).

**Operações identificadas:** `substring`, `cast`, `when`, `coalesce`.

**Funções auxiliares utilizadas:** `_format_date_time`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** em [DUR], `_cast_as_int` usa `try_cast`: um texto não numérico, nulo ou fora do intervalo de inteiro vira `0`, inclusive com ANSI ativado. Os `cast int` dos componentes da duração do Ericsson GSM (seção 3.1) não usam `try_cast`. A duração já normalizada é usada em [FIM].

### `co_numero_origem`

**Origem:** campo de número de origem de cada layout, com pré-processamento conforme o fluxo:

| Fluxo | Entrada da UDF (`numero_origem`) |
| :-- | :-- |
| Nokia | `coalesce(calling_number, orig_calling_number)` |
| Huawei VoLTE TIM | ATS: `tEL-URI` com pares invertidos; IBCF: dígitos de `sip:...`; outro tipo: `NULL` |
| Ericsson VoLTE Vivo | Primeiro trecho de `split(callingPartyNumber, ';')` |
| Demais 14 | Cópia do campo extraído |

**Colunas extraídas:** `numero_origem`, `numero_origem_original` (Nokia), `_numero_origem_ats_ibcf` e `tipo_cdr` (Huawei) e `_numero_origem_original` (Vivo).

**Coluna intermediária:** `numero_origem`, `_extracao_numero_origem` (struct, removida) e `numero_origem_extraido`.

**Linhagem:**

```text
origem → extração → pré-processamento do fluxo → numero_origem → _extract_numbers → _extracao_numero_origem.numero_extraido → numero_origem_extraido → [CH] → [SEL] → co_numero_origem
```

**Transformações realizadas:**

1. Pré-processamento do fluxo.
2. `extract_number`:
   - converte para texto e minúsculas e remove um `f` final. A UDF usa `remove_non_numeric=False`, portanto não remove pontuação e espaços de forma geral;
   - aplica `CLEAN_PATTERN`, que remove zeros iniciais e sufixos com oito ou mais dígitos iguais;
   - tenta primeiro o padrão do comprimento após a limpeza: 3–7 para serviços, 8–9 para intermediário, 10–11 para longo. Se não há padrão para esse comprimento ou a tentativa não produz um candidato aceito, percorre `FALLBACK_PATTERNS` e para no primeiro candidato aceito. A ordem é: móvel no fim, móvel no início, fixo no fim, fixo no início, CNG no fim, CNG no início, número a cobrar após `9090` e, por fim, móvel, fixo e CNG em qualquer posição, nessa ordem;
   - para cada padrão, `_extract_number` chama `search` uma vez e usa `match.group(match.lastindex)` da primeira ocorrência. Se a captura for rejeitada, a tentativa termina sem procurar outra ocorrência do mesmo padrão. Com CN opcional, `REJECTED_NUMBERS_PATTERN` rejeita capturas formadas por um único dígito repetido ou por dois blocos consecutivos, cada um com um dígito distinto do outro;
   - retorna o candidato aceito com `extracao_sucesso=True`. Se nenhum for aceito, retorna a entrada recebida pela UDF, sem a limpeza da busca, com `False`. Se a entrada for falsy, retorna `5599999999999` e `False` sem buscar candidatos.
3. [CH] e [SEL].

**Operações identificadas:** pandas UDF, `withColumn`, `drop`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_extract_numbers`, `extract_number`, `_extract_number`, `_search_number`, `_is_rejected_number`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** o valor final pode ser o número extraído, a entrada sem alteração ou o sentinela `5599999999999`. O indicador está em `ic_numero_origem_valido`.

### `ic_numero_origem_valido`

**Origem:** a mesma entrada de `co_numero_origem`.

**Colunas extraídas:** as mesmas de `co_numero_origem`.

**Coluna intermediária:** `_extracao_numero_origem.extracao_sucesso` → `sucesso_extracao_origem`.

**Linhagem:**

```text
numero_origem (pré-processado) → _extract_numbers → extracao_sucesso → sucesso_extracao_origem → [SEL] cast boolean → ic_numero_origem_valido
```

**Transformações realizadas:** recebe `extracao_sucesso` da mesma busca detalhada em [`co_numero_origem`](#co_numero_origem): `True` para candidato aceito e `False` quando não há candidato aceito ou a entrada é falsy.

**Operações identificadas:** pandas UDF, acesso a campo de struct, `cast boolean`.

**Funções auxiliares utilizadas:** `_extract_numbers`, `extract_number`.

**Tratamentos adicionais:** não pertence à chave e não tem preenchimento padrão.

### `co_numero_origem_original`

**Origem:** depende do fluxo:

| Fluxo | `numero_origem` antes de [CH] | Valor final em `co_numero_origem_original` |
| :-- | :-- | :-- |
| Huawei VoLTE TIM | [REST] com `_numero_origem_original`: ATS → `tEL-URI` bruto; IBCF → resultado da regex SIP, que pode ser `''`; outro tipo → `NULL` | O mesmo valor; `NULL` vira `__NULL__` em [CH]. `''` não é nulo e permanece `''`. |
| Ericsson VoLTE Vivo | [REST] com `_numero_origem_original`: texto completo de `callingPartyNumber`, inclusive `;verstat=...` | O mesmo valor; `NULL` vira `__NULL__` |
| Nokia | Sem restauração: `coalesce(calling_number, orig_calling_number)` | O mesmo valor; `NULL` vira `__NULL__` |
| Demais 14 | Sem restauração: cópia do campo extraído | O mesmo valor; `NULL` vira `__NULL__` |

**Colunas extraídas:** como em `co_numero_origem`.

**Coluna intermediária:** `numero_origem` e, quando existe, `_numero_origem_original`.

**Linhagem:**

```text
Com restauração: origem → _numero_origem_original → (após a UDF) numero_origem → [CH] → [SEL]
Sem restauração: origem → numero_origem (valor entregue à UDF) → [CH] → [SEL]
```

**Transformações realizadas:** restauração condicional (cópia de outra coluna); [CH]; [SEL].

**Operações identificadas:** `withColumn`, `drop`, `when`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_extract_phone_numbers`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** o nome sugere “número original”, mas nos 15 fluxos sem restauração o valor é o mesmo entregue à UDF, já pré-processado no Nokia.

### `co_numero_destino`

**Origem:**

| Fluxo | Entrada da UDF (`numero_destino`) |
| :-- | :-- |
| Nokia | `tipo_chamada` (de `record_type`) `== 'FORW'` → `forwarding_number`; senão `called_number` |
| Huawei VoLTE TIM | ATS: `called-Party-Address_tEL-URI` com pares invertidos; IBCF: regex SIP sobre `called-Party-Address_sIP-URI`; outro tipo: `NULL` |
| Demais 15 | Cópia do campo extraído |

**Colunas extraídas:** `numero_destino`; `numero_origem_encaminhamento` e `tipo_chamada` (Nokia); `_numero_destino_ats`, `_numero_destino_ibcf` e `tipo_cdr` (Huawei).

**Coluna intermediária:** `numero_destino`, `_extracao_numero_destino` e `numero_destino_extraido`.

**Linhagem:**

```text
origem → extração → pré-processamento → numero_destino → _extract_numbers → numero_destino_extraido → [CH] → [SEL] → co_numero_destino
```

**Transformações realizadas:** usa a mesma ordem de padrões, limite de ocorrências por padrão e regra de rejeição descritos em [`co_numero_origem`](#co_numero_origem), sobre a entrada de destino.

**Operações identificadas:** `when`, `regexp_replace`, `regexp_extract`, pandas UDF, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_extract_numbers`, `extract_number`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** no SS8BF, o encaminhamento influencia somente `tipo_chamada`, e não o destino.

### `ic_numero_destino_valido`

**Origem:** a mesma entrada de `co_numero_destino`.

**Colunas extraídas:** as mesmas de `co_numero_destino`.

**Coluna intermediária:** `sucesso_extracao_destino`.

**Linhagem:**

```text
numero_destino → _extract_numbers → extracao_sucesso → sucesso_extracao_destino → [SEL] → ic_numero_destino_valido
```

**Transformações realizadas:** recebe `extracao_sucesso` da busca de destino, com os mesmos critérios descritos em [`co_numero_origem`](#co_numero_origem): `True` para candidato aceito e `False` nos demais casos.

**Operações identificadas:** pandas UDF, `cast boolean`.

**Funções auxiliares utilizadas:** `_extract_numbers`, `extract_number`.

**Tratamentos adicionais:** nenhum.

### `co_numero_destino_original`

**Origem:**

| Fluxo | `numero_destino` antes de [CH] | Valor final em `co_numero_destino_original` |
| :-- | :-- | :-- |
| Huawei VoLTE TIM | [REST]: ATS → `_numero_destino_ats` bruto; IBCF → resultado da regex SIP, que pode ser `''`; outro → `NULL` | O mesmo valor; `NULL` vira `__NULL__` em [CH]. `''` permanece `''`. |
| Nokia | Sem restauração: `record_type` → `tipo_chamada`; `FORW` → `forwarding_number`, senão `called_number` | O mesmo valor; `NULL` vira `__NULL__` |
| Demais 15 | Sem restauração: cópia do campo extraído | O mesmo valor; `NULL` vira `__NULL__` |

**Colunas extraídas:** como em `co_numero_destino`.

**Coluna intermediária:** `numero_destino` e, no Huawei, `_numero_destino_original`.

**Linhagem:**

```text
Huawei: origem → _numero_destino_original → numero_destino (após a UDF) → [CH] → [SEL]
Demais: origem → numero_destino → [CH] → [SEL]
```

**Transformações realizadas:** restauração condicional ou nenhuma; [CH]; [SEL].

**Operações identificadas:** `when`, `withColumn`, `drop`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_extract_phone_numbers`, `_fill_primary_key_columns`.

**Tratamentos adicionais:** `orig_called_number` (Nokia), extraído como `numero_destino_original`, não chega a esta coluna.

### `de_resultado_chamada`

**Origem:**

| Tipo de regra | Fluxos | Valor não mapeado |
| :-- | :-- | :-- |
| Cópia do código bruto | Italtel (`call_final_status_information_final_status`), Sigma (`a_call_class`), PIT (`causeforterm`) | Não se aplica |
| Rótulo com fallback para o código | Ericsson VoLTE Vivo (`callPosition`) | Código recebido |
| Rótulo com fallback textual | Huawei NGN (`unknown`), LEGA/LEGB (`unknown`), AXE (`Desconexão Prematura`) | Texto fixo |
| Rótulo com fallback nulo | Nokia, Huawei VoLTE TIM, FCDR, 7N, Trópico Oi, PCL, SS8BF | `NULL` → `__NULL__` |
| Sem origem | Ericsson GSM, Huawei NGN TIM | `__NULL__` |

**Colunas extraídas:** `_resultado_chamada` ou `resultado_chamada`.

**Coluna intermediária:** `resultado_chamada`, com `_resultado_chamada` convertido em inteiro em Huawei TIM, FCDR, Trópico Oi e AXE.

**Linhagem:**

```text
código de origem → _resultado_chamada → (cast/abs/regex conforme o fluxo) → when/otherwise → resultado_chamada → [CH] → [SEL] → de_resultado_chamada
```

**Transformações realizadas:** classificação por código ou faixa, conforme as tabelas da seção 3.

**Operações identificadas:** `when`, `otherwise`, `isin`, `cast`, `abs`, `regexp_extract`.

**Funções auxiliares utilizadas:** `_fill_primary_key_columns`.

**Tratamentos adicionais:** as taxonomias diferem entre os fluxos. No Ericsson GSM, `callPosition` é extraída como `status_chamada` e não alimenta esta coluna.

### `co_resposta_sip`

**Origem:** `serviceReasonReturnCode` e `recordType` (Huawei VoLTE TIM, sendo o segundo o discriminador do parsing); campo 21 (Huawei NGN) e campo 25 (LEGA e LEGB). Os demais 13 fluxos não têm origem.

**Colunas extraídas:** `_resultado_chamada` e `tipo_cdr` (Huawei VoLTE TIM; `tipo_cdr` vem de `_tipo_cdr` via [META]), ou `codigo_resposta_sip` (campos CSV).

**Coluna intermediária:** `codigo_resposta_sip`.

**Linhagem:**

```text
Huawei VoLTE TIM: recordType → _tipo_cdr → [META] → tipo_cdr
                  serviceReasonReturnCode → _resultado_chamada
                  → iBCFRecord: regexp_extract do SIP cause + cast int; demais: cast int direto
                  → em ambos os ramos, when(>= 200), senão NULL inteiro
                  → codigo_resposta_sip (int) → [SEL] cast string e alias
Huawei NGN, LEGA, LEGB: campo CSV → codigo_resposta_sip (string) → [SEL] cast string e alias
Demais: [NUL] → codigo_resposta_sip (nulo sem tipo) → [SEL] cast string e alias
```

**Transformações realizadas:** derivação condicional (Huawei TIM), cópia ou nulo; cast para string.

**Operações identificadas:** `regexp_extract`, `cast`, `when`.

**Funções auxiliares utilizadas:** `add_source_metadata` (discriminador Huawei), `_fill_missing_columns` (fluxos sem fonte) e `_select_transformed_columns`.

**Tratamentos adicionais:** não pertence à chave e permanece `NULL` sem origem.

### `no_autenticacao`

**Origem:** Huawei VoLTE TIM (`calling-Party-Address-Generic` no ATS, `list-Of-Calling-Party-Address` no IBCF) e Ericsson VoLTE Vivo (segundo trecho de `callingPartyNumber`). Os demais 15 fluxos não têm origem.

**Colunas extraídas:** `_numero_origem_auth`, `_numero_origem_ats_ibcf`, `tipo_cdr` e `_numero_origem_original`.

**Coluna intermediária:** `_autenticacao` → `autenticacao`.

**Linhagem:**

```text
Huawei ATS:  _numero_origem_auth → regexp_extract('(verstat=[a-zA-Z\-]+)', 0) → '' vira NULL → _autenticacao → [AUT]
Huawei IBCF: _numero_origem_ats_ibcf (texto JSON completo) → mesma regex → _autenticacao → [AUT]
Huawei outro tipo: NULL → [AUT] → NULL
Vivo:        try_element_at(split(_numero_origem_original, ';'), 2) → _autenticacao → [AUT]
Demais:      sem _autenticacao → lit(None) → NULL
```

**Transformações realizadas:** extração por regex ou divisão, seguida de classificação por prefixo.

**Operações identificadas:** `regexp_extract`, `split`, `try_element_at`, `startswith`, `when`.

**Funções auxiliares utilizadas:** `_add_tn_validation_status`.

**Tratamentos adicionais:** valores com prefixos não previstos viram `NULL`.

### `no_prestadora_cdr`

**Origem:** argumento `operator` não vazio ou segmento `-4` de `__teleutils_source_path` conforme [META], inclusive quando a coluna interna já existe no Parquet de origem. Nenhum catálogo mapeia uma coluna `prestadora`.

**Colunas extraídas:** `prestadora`.

**Coluna intermediária:** `prestadora`, mantida sem alteração.

**Linhagem:**

```text
Com argumento: operator (não vazio) → lit(operator) → prestadora → [SEL]
Sem argumento: __teleutils_source_path → parse_url PATH → split('/') → try_element_at(-4)
              → url_decode (preservando + literal) → validação do valor inferido → prestadora → [SEL]
```

**Transformações realizadas:** inferência do caminho ou literal; cast e renomeação.

**Operações identificadas:** `lit`, `parse_url`, `split`, `try_element_at`, `regexp_replace`, `url_decode`.

**Funções auxiliares utilizadas:** `add_source_metadata`, `validate_metadata_arguments`.

**Tratamentos adicionais:** no Nokia, o valor também define o MNC das células.

### `co_rota_entrada`

**Origem:** campo de rota de entrada de cada layout. Os 17 fluxos têm origem.

**Colunas extraídas:** `rota_entrada`.

**Coluna intermediária:** `rota_entrada`, mantida sem alteração.

**Linhagem:**

```text
origem → rota_entrada → [CH] → [SEL] → co_rota_entrada
```

**Transformações realizadas:** cópia; [CH].

**Operações identificadas:** `alias`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_fill_primary_key_columns`.

**Tratamentos adicionais:** no SS8BF, é `ingress_sip_endpoint_address`. Em LEGA e LEGB, os índices diferem (17 e 14).

### `co_rota_saida`

**Origem:** campo de rota de saída. Os 17 fluxos têm origem.

**Colunas extraídas:** `rota_saida`.

**Coluna intermediária:** `rota_saida`.

**Linhagem:**

```text
origem → rota_saida → [CH] → [SEL] → co_rota_saida
```

**Transformações realizadas:** cópia; [CH].

**Operações identificadas:** `alias`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_fill_primary_key_columns`.

**Tratamentos adicionais:** em LEGA e LEGB, os índices diferem (18 e 15).

### `co_bilhetador`

**Origem:** identificador da central ou bilhetador. Os 17 fluxos têm origem.

**Colunas extraídas:** `bilhetador`.

**Coluna intermediária:** `bilhetador`.

**Linhagem:**

```text
origem → bilhetador → [CH] → [SEL] → co_bilhetador
```

**Transformações realizadas:** cópia; [CH].

**Operações identificadas:** `alias`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_fill_primary_key_columns`.

**Tratamentos adicionais:** nenhum.

### `co_cgi_origem`

**Origem:**

| Fluxo | Construção de `celula_origem` |
| :-- | :-- |
| Ericsson GSM | `firstCallingLocationInformation.{mcc,mnc,lac,ci_sac}` → `_build_composite_column('-')`, com LAC e CI/SAC em `lpad(5)` |
| Nokia | `'724'` + MNC por `prestadora` + `calling_subs_first_lac` + `calling_subs_first_ci`, com `lpad(5)` |
| Huawei VoLTE TIM | `accessNetworkInformation` → `_id_celula_hex` → `_format_cell_id('smp_huawei_volte_tim')` → somente em `oRIGINATING-ROLE` |
| Ericsson VoLTE Vivo | `firstCallingLocInf` → `celula_origem_hex` → `_format_cell_id('default')` |
| Demais 13 | Sem origem → `NULL` |

**Colunas extraídas:** componentes `celula_origem_*`, `_informacao_rede` ou `celula_origem_hex`.

**Coluna intermediária:** `celula_origem`; no Huawei, `_id_celula`.

**Linhagem:**

```text
componentes/identificador hexadecimal → composição ou decodificação → celula_origem → [SEL] → co_cgi_origem
```

**Transformações realizadas:** composição tudo-ou-nulo (GSM) ou decodificação hexadecimal com `concat_ws`, que ignora componentes nulos (VoLTE).

**Operações identificadas:** `lpad`, `concat_ws`, `when`, `substring`, `conv`, `cast`, `shiftright`, `bitwiseAND`, `length`.

**Funções auxiliares utilizadas:** `_build_composite_column`, `_concat_or_null`, `_null_if_blank`, `_extract_cell_info`, `_format_cell_id`.

**Tratamentos adicionais:**

- `lpad` trunca componentes com mais de 5 caracteres.
- No VoLTE, um comprimento diferente de 13, 16 ou 20 preserva o valor recebido.
- No VoLTE, o resultado pode ser parcial quando um componente convertido é nulo.

### `co_cgi_origem_hex`

**Origem:** `accessNetworkInformation` (Huawei VoLTE TIM) e `firstCallingLocInf` (Ericsson VoLTE Vivo). Os demais fluxos não têm origem.

**Colunas extraídas:** `_informacao_rede` e `celula_origem_hex`.

**Coluna intermediária:** `_id_celula_hex` (Huawei) e `celula_origem_hex` (Vivo).

**Linhagem:**

```text
Huawei: _informacao_rede → regexp_extract('3gpp=([0-9a-fA-F]+);?', 1) → _id_celula_hex → when(oRIGINATING-ROLE) → celula_origem_hex
Vivo:   firstCallingLocInf → celula_origem_hex (cópia)
```

**Transformações realizadas:** extração por regex condicionada ao papel (Huawei); cópia (Vivo).

**Operações identificadas:** `regexp_extract`, `when`.

**Funções auxiliares utilizadas:** `_extract_cell_info`.

**Tratamentos adicionais:** no Huawei, um texto sem correspondência produz `''`, e não `NULL`.

### `no_tecnologia_celula_origem`

**Origem:** `accessNetworkInformation` (Huawei VoLTE TIM) e `firstCallingAccessNetInf` (Ericsson VoLTE Vivo).

**Colunas extraídas:** `_informacao_rede` e `_informacao_rede_origem`.

**Coluna intermediária:** `_tecnologia_celula` (Huawei).

**Linhagem:**

```text
Huawei: _informacao_rede → split(';')[0] → _tecnologia_celula → when(oRIGINATING-ROLE) → tecnologia_celula_origem
Vivo:   _informacao_rede_origem → split(';')[0] → tecnologia_celula_origem
Demais: [NUL] → NULL
```

**Transformações realizadas:** primeiro trecho separado por `;`.

**Operações identificadas:** `split`, `getItem(0)`, `when`.

**Funções auxiliares utilizadas:** `_extract_cell_info`.

**Tratamentos adicionais:** nenhum.

### `co_imei_origem`

**Origem:**

| Fluxo | Regra |
| :-- | :-- |
| Ericsson GSM | `callingSubscriberIMEI.type_allocation_code` + `.serial_number`, sem separador, tudo-ou-nulo |
| Nokia | `calling_imei`, cópia |
| Huawei VoLTE TIM | `_imei` quando `_info_imei == 'iMEI'`, somente em `oRIGINATING-ROLE` |
| Ericsson VoLTE Vivo | `callingSubscriberIMEI` com `translate('-', '')` |
| Demais 13 | `NULL` |

**Colunas extraídas:** `imei_origem_tac`, `imei_origem_sn`, `imei_origem`, `_info_imei` e `_imei`.

**Coluna intermediária:** `imei_origem`; no Huawei, `_imei`.

**Linhagem:**

```text
origem → composição/filtro/limpeza do fluxo → imei_origem → [SEL] → co_imei_origem
```

**Transformações realizadas:** composição, filtro por tipo, remoção de hífens ou cópia.

**Operações identificadas:** `concat_ws`, `when`, `translate`.

**Funções auxiliares utilizadas:** `_build_composite_column`.

**Tratamentos adicionais:** nenhum.

### `co_imsi_origem`

**Origem:**

| Fluxo | Regra |
| :-- | :-- |
| Ericsson GSM | `callingSubscriberIMSI.{mcc,mnc,msin}`, sem separador, tudo-ou-nulo |
| Nokia | `calling_imsi`, cópia |
| Huawei VoLTE TIM | `list-of-subscription-ID` → `from_json(...).getItem(0)` → `info_value` se `info_type == 'eND-USER-IMSI'`, somente em `oRIGINATING-ROLE` |
| Ericsson VoLTE Vivo | `callingSubscriberIMSI`, cópia |
| Demais 13 | `NULL` |

**Colunas extraídas:** `imsi_origem_mcc`, `imsi_origem_mnc`, `imsi_origem_msin`, `imsi_origem` e `_info_imsi`.

**Coluna intermediária:** `imsi_origem`; no Huawei, `_imsi_parsed` (removida) e `_imsi`.

**Linhagem:**

```text
origem → composição/parsing do fluxo → imsi_origem → [SEL] → co_imsi_origem
```

**Transformações realizadas:** composição, parsing JSON condicional ou cópia.

**Operações identificadas:** `concat_ws`, `from_json`, `getItem`, `when`.

**Funções auxiliares utilizadas:** `_build_composite_column`.

**Tratamentos adicionais:** no Huawei, um array vazio produz nulo com ANSI desativado e erro com ANSI ativado (seção 8).

### `ed_ip_origem`

**Origem:** nenhuma. Nenhum catálogo ou transformador cria `ip_origem`.

**Colunas extraídas:** Não aplicável.

**Coluna intermediária:** `ip_origem`, criada nula [NUL].

**Linhagem:**

```text
[NUL] → NULL → [SEL] cast string → ed_ip_origem
```

**Transformações realizadas:** criação nula e cast.

**Operações identificadas:** `lit(None)`, `cast`.

**Funções auxiliares utilizadas:** `_fill_missing_columns`.

**Tratamentos adicionais:** é sempre `NULL` nos 17 fluxos.

### `nu_porta_ip_origem`

**Origem:** nenhuma.

**Colunas extraídas:** Não aplicável.

**Coluna intermediária:** `porta_ip_origem`, criada nula.

**Linhagem:**

```text
[NUL] → NULL → [SEL] cast int → nu_porta_ip_origem
```

**Transformações realizadas:** criação nula e cast.

**Operações identificadas:** `lit(None)`, `cast`.

**Funções auxiliares utilizadas:** `_fill_missing_columns`.

**Tratamentos adicionais:** é sempre `NULL`.

### `co_cgi_destino`

**Origem:** mesma estrutura de `co_cgi_origem`, com os campos de destino: `firstCalledLocationInformation.*` (Ericsson GSM), `called_subs_first_lac` e `called_subs_first_ci` (Nokia), `tERMINATING-ROLE` (Huawei) e `firstCalledLocInfo` (Vivo).

**Colunas extraídas:** componentes `celula_destino_*`, `_informacao_rede` ou `celula_destino_hex`.

**Coluna intermediária:** `celula_destino`.

**Linhagem:**

```text
componentes/identificador hexadecimal → composição ou decodificação → celula_destino → [SEL] → co_cgi_destino
```

**Transformações realizadas:** as mesmas de `co_cgi_origem`.

**Operações identificadas:** as mesmas de `co_cgi_origem`.

**Funções auxiliares utilizadas:** `_build_composite_column`, `_extract_cell_info`, `_format_cell_id`.

**Tratamentos adicionais:** é `NULL` nos 13 fluxos STFC.

### `co_cgi_destino_hex`

**Origem:** `accessNetworkInformation` em `tERMINATING-ROLE` (Huawei) e `firstCalledLocInfo` (Vivo).

**Colunas extraídas:** `_informacao_rede` e `celula_destino_hex`.

**Coluna intermediária:** `_id_celula_hex` e `celula_destino_hex`.

**Linhagem:**

```text
Huawei: _informacao_rede → regex 3gpp → _id_celula_hex → when(tERMINATING-ROLE) → celula_destino_hex
Vivo:   firstCalledLocInfo → celula_destino_hex
```

**Transformações realizadas:** extração condicional (Huawei) ou cópia (Vivo).

**Operações identificadas:** `regexp_extract`, `when`.

**Funções auxiliares utilizadas:** `_extract_cell_info`.

**Tratamentos adicionais:** pode ser `''` no Huawei.

### `no_tecnologia_celula_destino`

**Origem:** `accessNetworkInformation` em `tERMINATING-ROLE` (Huawei) e `firstCalledAccessNetInf` (Vivo).

**Colunas extraídas:** `_informacao_rede` e `_informacao_rede_destino`.

**Coluna intermediária:** `_tecnologia_celula` (Huawei).

**Linhagem:**

```text
Huawei: split(';')[0] → when(tERMINATING-ROLE) → tecnologia_celula_destino
Vivo:   _informacao_rede_destino → split(';')[0] → tecnologia_celula_destino
```

**Transformações realizadas:** primeiro trecho separado por `;`.

**Operações identificadas:** `split`, `getItem`, `when`.

**Funções auxiliares utilizadas:** `_extract_cell_info`.

**Tratamentos adicionais:** nenhum.

### `co_imei_destino`

**Origem:** `calledSubscriberIMEI.*` (Ericsson GSM), `called_imei` (Nokia), `_imei` em `tERMINATING-ROLE` (Huawei) e `calledSubscriberIMEI` sem hífens (Vivo).

**Colunas extraídas:** `imei_destino_tac`, `imei_destino_sn`, `imei_destino`, `_info_imei` e `_imei`.

**Coluna intermediária:** `imei_destino`.

**Linhagem:**

```text
origem → composição/filtro/limpeza → imei_destino → [SEL] → co_imei_destino
```

**Transformações realizadas:** as mesmas de `co_imei_origem`.

**Operações identificadas:** `concat_ws`, `when`, `translate`.

**Funções auxiliares utilizadas:** `_build_composite_column`.

**Tratamentos adicionais:** é `NULL` nos 13 fluxos STFC.

### `co_imsi_destino`

**Origem:** `calledSubscriberIMSI.*` (Ericsson GSM), `called_imsi` (Nokia), `_imsi` em `tERMINATING-ROLE` (Huawei) e `calledSubscriberIMSI` (Vivo).

**Colunas extraídas:** `imsi_destino_*`, `imsi_destino` e `_info_imsi`.

**Coluna intermediária:** `imsi_destino`; no Huawei, `_imsi`.

**Linhagem:**

```text
origem → composição/parsing → imsi_destino → [SEL] → co_imsi_destino
```

**Transformações realizadas:** as mesmas de `co_imsi_origem`.

**Operações identificadas:** `concat_ws`, `from_json`, `getItem`, `when`.

**Funções auxiliares utilizadas:** `_build_composite_column`.

**Tratamentos adicionais:** no Huawei, `_imsi` vem do mesmo `list-of-subscription-ID` usado na origem e muda de lado conforme o papel do nó.

### `ed_ip_destino`

**Origem:** nenhuma.

**Colunas extraídas:** Não aplicável.

**Coluna intermediária:** `ip_destino`, criada nula.

**Linhagem:**

```text
[NUL] → NULL → [SEL] → ed_ip_destino
```

**Transformações realizadas:** criação nula e cast string.

**Operações identificadas:** `lit(None)`, `cast`.

**Funções auxiliares utilizadas:** `_fill_missing_columns`.

**Tratamentos adicionais:** é sempre `NULL`.

### `nu_porta_ip_destino`

**Origem:** nenhuma.

**Colunas extraídas:** Não aplicável.

**Coluna intermediária:** `porta_ip_destino`, criada nula.

**Linhagem:**

```text
[NUL] → NULL → [SEL] cast int → nu_porta_ip_destino
```

**Transformações realizadas:** criação nula e cast int.

**Operações identificadas:** `lit(None)`, `cast`.

**Funções auxiliares utilizadas:** `_fill_missing_columns`.

**Tratamentos adicionais:** é sempre `NULL`.

### `de_agente_usuario`

**Origem:** `user-Agent-Value` (Huawei VoLTE TIM). Os demais fluxos não têm origem.

**Colunas extraídas:** `agente_usuario`.

**Coluna intermediária:** `agente_usuario`, mantida sem alteração.

**Linhagem:**

```text
Huawei TIM: user-Agent-Value → agente_usuario → [SEL] → de_agente_usuario
Demais:     [NUL] → NULL
```

**Transformações realizadas:** cópia e renomeação.

**Operações identificadas:** `alias`, `cast`.

**Funções auxiliares utilizadas:** `_fill_missing_columns`.

**Tratamentos adicionais:** nenhum.

### `co_esquema_extracao`

**Origem:** argumento `cdr_schema` da extração.

**Colunas extraídas:** `esquema`.

**Coluna intermediária:** `esquema`, mantida sem alteração.

**Linhagem:**

```text
cdr_schema → lit → esquema → [SEL] → co_esquema_extracao
```

**Transformações realizadas:** valor constante por execução.

**Operações identificadas:** `lit`, `cast`.

**Funções auxiliares utilizadas:** `add_source_metadata`.

**Tratamentos adicionais:** o valor é a chave do catálogo, como `stfc_pit_claro`.

### `no_tipo_cdr`

**Origem:**

| Caminho | Fluxos | Valor |
| :-- | :-- | :-- |
| Coluna do layout | Huawei VoLTE TIM (`recordType`), Sigma (`format`, sem hífens finais), FCDR Vivo (campo 1) | `_tipo_cdr`, inclusive quando nula |
| Metadado | Demais 14 | Argumento `cdr_type` não vazio ou segmento `-2` de `__teleutils_source_path` conforme [META], inclusive quando essa coluna já existe no Parquet |

**Colunas extraídas:** `_tipo_cdr` (removida após a extração) e `tipo_cdr`.

**Coluna intermediária:** `tipo_cdr`.

**Linhagem:**

```text
Fluxo A: campo do layout → _tipo_cdr → add_source_metadata → tipo_cdr → [SEL]
Fluxo B: cdr_type não vazio → lit(cdr_type) → tipo_cdr → [SEL]
Fluxo C: sem _tipo_cdr nem argumento → __teleutils_source_path → parse_url PATH → split('/')
         → try_element_at(-2) → url_decode → validação do valor inferido → tipo_cdr → [SEL]
```

**Transformações realizadas:** cópia ou inferência; cast e renomeação.

**Operações identificadas:** `col`, `lit`, `parse_url`, `split`, `try_element_at`, `regexp_replace`, `url_decode`.

**Funções auxiliares utilizadas:** `add_source_metadata`.

**Tratamentos adicionais:** no Huawei, o mesmo valor separa os ramos ATS e IBCF.

### `no_arquivo_origem`

**Origem:**

| Caminho | Fluxos | Valor |
| :-- | :-- | :-- |
| Coluna do layout com fallback | Ericsson VoLTE Vivo (`source_filename`), Sigma (`source_file`, sem hífens finais) | `coalesce(coluna, nome inferido)`: só recorre ao nome inferido quando o campo mapeado é nulo |
| Caminho | Demais 15 | Último segmento decodificado de `__teleutils_source_path` conforme [META] |

**Colunas extraídas:** `arquivo_origem`.

**Coluna intermediária:** `arquivo_origem`.

**Linhagem:**

```text
Parquet: coluna interna preexistente ou caminho fornecido por Spark → __teleutils_source_path
Texto: _metadata.file_path → __teleutils_source_path
__teleutils_source_path → parse_url PATH → split('/') → último segmento decodificado
→ nome inferido, usado diretamente ou com coalesce(coluna mapeada, nome inferido)
→ arquivo_origem → [SEL] → no_arquivo_origem
```

**Transformações realizadas:** inferência do nome do arquivo; `coalesce` com a coluna mapeada.

**Operações identificadas:** `parse_url`, `split`, `try_element_at`, `regexp_replace`, `url_decode`, `coalesce`.

**Funções auxiliares utilizadas:** `add_source_metadata`.

**Tratamentos adicionais:** o nome inferido não é validado em [META]. O valor de `arquivo_origem` é a chave de agrupamento de `dt_referencia_arquivo_origem`.

### `dt_referencia_arquivo_origem`

**Origem:** derivada de `data_hora` e do valor de `arquivo_origem` após [META]. Este pode vir do campo mapeado ou do nome inferido, inclusive a partir de `__teleutils_source_path` já presente no Parquet de origem (ver `no_arquivo_origem`).

**Colunas extraídas:** as mesmas de `no_arquivo_origem` e `dh_chamada`.

**Coluna intermediária:** `_data_chamada`, que existe somente na agregação, e `data_referencia_arquivo`.

**Linhagem:**

```text
data_hora (normalizada) + arquivo_origem → filtro (arquivo não nulo, data ≠ MIN_SAFE_DATE)
→ groupBy(arquivo_origem, to_date(data_hora)).count() → groupBy(arquivo_origem).max_by(data, struct(count, data))
→ left join por arquivo_origem → data_referencia_arquivo → [SEL] cast date
```

**Transformações realizadas:** agregação e junção.

**Operações identificadas:** `where`, `groupBy`, `count`, `max_by`, `struct`, `to_date`, `join`, `drop`, `alias`.

**Funções auxiliares utilizadas:** `_add_source_file_reference_date`.

**Tratamentos adicionais:** o resultado é `NULL` quando não há data elegível ou `arquivo_origem` é nulo. É a única coluna produzida por agregação e junção.

### `no_tipo_chamada`

**Origem:**

| Tipo | Fluxos | Regra |
| :-- | :-- | :-- |
| Cópia | Ericsson GSM (`CallModule`), Nokia (`record_type`), Huawei VoLTE TIM (`role-of-Node`) | Valor recebido |
| Cast | PCL | `_tipo_chamada` recebe cast explícito para string ao produzir `tipo_chamada`, sem atribuição de rótulo |
| Normalização | Italtel | `regexp_replace(' ', '_')` |
| Rótulo | Vivo VoLTE, Huawei NGN, FCDR, Trópico Oi, AXE | Fallback para o código no Vivo VoLTE e `unknown` no Huawei NGN. No FCDR e no Trópico Oi, tipo sem rótulo resulta em `NULL` intermediário. No AXE, `'01'` a `'09'`, `'0A'` e `'0B'` recebem rótulos; só os demais códigos ou o valor nulo resultam em `NULL`. Em todos os fluxos, [CH] troca o `NULL` por `__NULL__`. |
| Regra derivada | PIT (`originatingoperator`), SS8BF (identificadores + encaminhamento) | Seções 3.16 e 3.17 |
| Constante | LEGA, LEGB | `'tandem'` |
| Sem origem | Sigma, Huawei NGN TIM, 7N | `__NULL__` |

**Colunas extraídas:** `tipo_chamada`, `_tipo_chamada`, `_prestadora_origem`, `_identificador_origem`, `_identificador_destino` e `_numero_encaminhado`.

**Coluna intermediária:** `tipo_chamada`.

**Linhagem:**

```text
origem → regra do fluxo → tipo_chamada → [CH] → [SEL] cast string → no_tipo_chamada → partitionBy
```

**Transformações realizadas:** cópia, cast explícito, normalização, classificação, criação de constante ou preenchimento com sentinela.

**Operações identificadas:** `when`, `otherwise`, `regexp_replace`, `isin`, `isNotNull`, `lit`, `cast`, `coalesce`.

**Funções auxiliares utilizadas:** `_fill_primary_key_columns`, `_write_parquet`.

**Tratamentos adicionais:** é a coluna de partição. O valor é representado pelo diretório `no_tipo_chamada=<valor>` e não fica no corpo dos arquivos. No Nokia e no Huawei, também controla regras de outras colunas.


# 5. Etapa final de geração do Parquet

**Responsável:** [`CDRBaseTransformer._write_parquet`](../src/teleutils/core/transformers/base_transformer.py#L698), chamado ao fim de cada `transform_<schema>` com o DataFrame devolvido por `_apply_standard_pipeline`.

**Sequência:**

1. `_validate_timestamp_type()` verifica, quando a validação está ativa, se a sessão do transformador ainda usa `spark.sql.timestampType=TIMESTAMP_NTZ`; se não, levanta `ValueError` antes da escrita. Se o construtor desativou a validação (seção 1.1), essa chamada não verifica a configuração. A projeção continua aplicando os casts explícitos.
2. [`_select_transformed_columns`](../src/teleutils/core/transformers/base_transformer.py#L671) executa um único `select` com `F.col(origem).cast(tipo).alias(destino)` para cada entrada de `TARGET_SCHEMA`, na ordem do contrato. Colunas fora do contrato são **excluídas**, entre elas `servico`, `status_chamada`, `tecnologia_fornecedor`, `_tipo_registro`, colunas `_` remanescentes e componentes de célula, IMSI e IMEI.
3. `df.write.mode("overwrite").partitionBy("no_tipo_chamada").parquet(target_file)` grava o resultado. É a ação que materializa o plano lazy.

**Transformações imediatamente anteriores:** as do pipeline comum (seção 2.3). Não há transformação de conteúdo na projeção final além do cast.

**Schema final:** são 39 colunas lógicas com os tipos de `TARGET_SCHEMA`. Fisicamente, `no_tipo_chamada` é representada pelo diretório da partição e não fica no corpo dos arquivos. A ordem é a da projeção; a ordem observada em uma releitura externa não é garantida por este código.

Em todas as linhas, a operação é **cast + renomeação (alias)**. O cast explicita o tipo do contrato mesmo quando a coluna já tem esse tipo ou é nula. Quando há conversão, ela pode alterar a representação, como no caso de `codigo_resposta_sip` inteiro no Huawei VoLTE TIM.

| Coluna anterior | Operação | Coluna final |
| :-- | :-- | :-- |
| `referencia` | Cast `string` + renomeação. | `co_referencia` |
| `referencia_sip` | Cast `string` + renomeação. | `co_referencia_sip` |
| `data_hora_referencia` | Cast `timestamp_ntz` (o valor já é timestamp depois de [TS] e [CH]) + renomeação. | `dh_referencia` |
| `data_hora` | Cast `timestamp_ntz` (o valor já é timestamp depois de [TS] e [CH]) + renomeação. | `dh_chamada` |
| `data_hora_fim` | Cast `timestamp_ntz` (o valor já é timestamp depois de [TS] e [CH]) + renomeação. | `dh_fim_chamada` |
| `duracao` | Cast `integer` (o valor já é inteiro depois de [DUR] e [CH]) + renomeação. | `qt_duracao_segundos` |
| `numero_origem_extraido` | Cast `string` + renomeação. | `co_numero_origem` |
| `sucesso_extracao_origem` | Cast `boolean` (o campo do struct já é boolean) + renomeação. | `ic_numero_origem_valido` |
| `numero_origem` | Cast `string` + renomeação. | `co_numero_origem_original` |
| `numero_destino_extraido` | Cast `string` + renomeação. | `co_numero_destino` |
| `sucesso_extracao_destino` | Cast `boolean` (o campo do struct já é boolean) + renomeação. | `ic_numero_destino_valido` |
| `numero_destino` | Cast `string` + renomeação. | `co_numero_destino_original` |
| `resultado_chamada` | Cast `string` + renomeação. | `de_resultado_chamada` |
| `codigo_resposta_sip` | Cast `string` + renomeação. Entrada inteira no Huawei VoLTE TIM, string no Huawei NGN e no Trópico Claro LEGA/LEGB, ou nulo sem tipo criado por [NUL] nos 13 fluxos sem fonte. | `co_resposta_sip` |
| `autenticacao` | Cast `string` + renomeação. | `no_autenticacao` |
| `prestadora` | Cast `string` + renomeação. | `no_prestadora_cdr` |
| `rota_entrada` | Cast `string` + renomeação. | `co_rota_entrada` |
| `rota_saida` | Cast `string` + renomeação. | `co_rota_saida` |
| `bilhetador` | Cast `string` + renomeação. | `co_bilhetador` |
| `celula_origem` | Cast `string` + renomeação. | `co_cgi_origem` |
| `celula_origem_hex` | Cast `string` + renomeação. | `co_cgi_origem_hex` |
| `tecnologia_celula_origem` | Cast `string` + renomeação. | `no_tecnologia_celula_origem` |
| `imei_origem` | Cast `string` + renomeação. | `co_imei_origem` |
| `imsi_origem` | Cast `string` + renomeação. | `co_imsi_origem` |
| `ip_origem` | Cast `string` + renomeação. | `ed_ip_origem` |
| `porta_ip_origem` | Cast `integer` de um nulo sem tipo + renomeação. | `nu_porta_ip_origem` |
| `celula_destino` | Cast `string` + renomeação. | `co_cgi_destino` |
| `celula_destino_hex` | Cast `string` + renomeação. | `co_cgi_destino_hex` |
| `tecnologia_celula_destino` | Cast `string` + renomeação. | `no_tecnologia_celula_destino` |
| `imei_destino` | Cast `string` + renomeação. | `co_imei_destino` |
| `imsi_destino` | Cast `string` + renomeação. | `co_imsi_destino` |
| `ip_destino` | Cast `string` + renomeação. | `ed_ip_destino` |
| `porta_ip_destino` | Cast `integer` de um nulo sem tipo + renomeação. | `nu_porta_ip_destino` |
| `agente_usuario` | Cast `string` + renomeação. | `de_agente_usuario` |
| `esquema` | Cast `string` + renomeação. | `co_esquema_extracao` |
| `tipo_cdr` | Cast `string` + renomeação. | `no_tipo_cdr` |
| `arquivo_origem` | Cast `string` + renomeação. | `no_arquivo_origem` |
| `data_referencia_arquivo` | Cast `date` (o valor já é date) + renomeação. | `dt_referencia_arquivo_origem` |
| `tipo_chamada` | Cast + renomeação; a coluna final é usada em `partitionBy`. | `no_tipo_chamada` |

# 6. Funções auxiliares específicas

### `PARQUET_DEFAULT_SCHEMAS` e `CDRParquetSchema`

**Localização:**

- módulo `teleutils.core.extractors.schemas.parquet`;
- arquivo [`schemas/parquet.py`](../src/teleutils/core/extractors/schemas/parquet.py#L38);
- classe `CDRParquetSchema`, uma dataclass congelada.

**Finalidade:** declarar, por layout Parquet, os pares `(origem, destino)`, a descrição do job e o `fill_char`.

**Entradas:** `name`, `column_mapping`, `job_description` e `fill_char`.

**Saídas:** o contrato validado estruturalmente em `__post_init__`, com mapeamento não vazio e tuplas de duas strings.

**Colunas impactadas:** todas as colunas extraídas dos 6 fluxos Parquet.

**Transformação realizada:** nenhuma; é configuração consumida pelo extrator. Define as renomeações da extração e, no Sigma, a remoção de `-+$`.

### `TEXT_DEFAULT_SCHEMAS` e `CDRTextSchema`

**Localização:**

- módulo `teleutils.core.extractors.schemas.text`;
- arquivo [`schemas/text.py`](../src/teleutils/core/extractors/schemas/text.py#L43);
- classe `CDRTextSchema`.

**Finalidade:** declarar o leitor, o delimitador, o schema, o cabeçalho, o filtro, os índices ou posições, as larguras, os nomes de saída e o `fill_char` dos 11 layouts de texto.

**Entradas:** os atributos do contrato.

**Saídas:** o contrato validado. Índices e nomes têm o mesmo tamanho; `column_sizes` é vazio ou do mesmo tamanho dos índices; não há índice negativo; o maior índice cabe no `StructType`; e a coluna do filtro deve estar entre os nomes de saída.

**Colunas impactadas:** todas as colunas extraídas dos 11 fluxos de texto.

**Transformação realizada:** nenhuma; é configuração. Define a seleção por índice, os recortes e os filtros (`_tipo_registro == "<"`, `"#"`, `"5"`; `_data_hora is not null`).

### `stfc_pit_claro_schema` e `stfc_ss8bf_claro_schema`

**Localização:**

- módulo `teleutils.core.extractors.schemas._claro`;
- arquivo [`schemas/_claro.py`](../src/teleutils/core/extractors/schemas/_claro.py).

**Finalidade:** declarar os `StructType` posicionais (110 e 222 campos string) usados pelo leitor CSV de PIT e SS8BF.

**Entradas:** nenhuma; são constantes.

**Saídas:** os schemas Spark.

**Colunas impactadas:** as 12 colunas extraídas de cada um desses fluxos. Os índices de `TEXT_DEFAULT_SCHEMAS` apontam para estes campos.

**Transformação realizada:** nenhuma. Fornecem os nomes originais (`recordtype`, `setuptime`, `record_id` etc.) e garantem leitura como string, sem inferência.

### `_check_output_format` e `_VALID_OUTPUT_FORMATS`

**Localização:**

- módulo `teleutils.core.transformers.transformers`;
- arquivo [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L84);
- função de módulo.

**Finalidade:** rejeitar valores de `output_format` fora de `{"default", "smp_ericsson_gsm_tim", "smp_huawei_volte_tim", "smp_nokia_algar"}`.

**Entradas:** `output_format` e o conjunto de valores válidos.

**Saídas:** nenhuma, ou `ValueError`.

**Colunas impactadas:** nenhuma diretamente. Condiciona o formato de célula em `_format_cell_id`.

**Transformação realizada:** nenhuma. É usada por `transform_smp_ericsson_gsm`, `_format_cell_id` e `CDRTransformer.transform`.

### `CDRTransformer.__init__`

**Localização:** classe `CDRTransformer`, em [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L465).

**Finalidade:** chamar o construtor base, que cria a nova sessão `TIMESTAMP_NTZ` e os literais `min_safe_date` e `null_sentinel_value`, e criar `default_mcc`, `claro_mnc` e `algar_mnc`.

**Entradas:** `spark`.

**Saídas:** a instância.

**Colunas impactadas:** `celula_origem` e `celula_destino` do Nokia, por meio das constantes de MCC e MNC.

**Transformação realizada:** nenhuma; cria expressões literais.

### `CDRTransformer.transform`

**Localização:** classe `CDRTransformer`, em [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L490).

**Finalidade:** despachante genérico que procura `transform_<cdr_schema>` em `globals()`.

**Entradas:** `source_file`, `target_file`, `cdr_schema` e `output_format`.

**Saídas:** o retorno do transformador encontrado.

**Colunas impactadas:** nenhuma. Não há função global com esse nome, então o método sempre levanta `ValueError`. O orquestrador não o usa.

**Transformação realizada:** nenhuma.

# Funções auxiliares comuns

## Funções em nível de módulo

| Nome | Localização | Finalidade | Entradas | Saídas | Colunas impactadas | Fluxos que a utilizam |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| `_null_if_blank` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L104) | Converte em `NULL` o texto vazio ou só com espaços. Valores não vazios são preservados sem `trim`. | Nome de coluna | `Column` | Componentes de datas, células, IMSI e IMEI | Todos os que usam `_build_composite_column` |
| `_concat_or_null` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L126) | `concat_ws` somente se nenhum componente for nulo; caso contrário, `NULL`. | Separador e colunas | `Column` | Idem | Idem |
| `_build_composite_column` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L161) | Aplica `_null_if_blank` aos componentes nomeados e `lpad(5,'0')` aos indicados (o `lpad` trunca valores maiores) e chama `_concat_or_null`. Componentes recebidos como `Column` não são normalizados. | Separador, componentes e colunas com preenchimento | `Column` | `data_hora`, `data_hora_fim`, `celula_*`, `imsi_*`, `imei_*` | Ericsson GSM, Nokia e, via `_concat_date_time`, 11 fluxos |
| `_concat_date_time` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L208) | `data_hora` = data + hora; `data_hora_fim` = data + hora de término quando ambas as colunas existem. | DataFrame e nomes das colunas | DataFrame | `data_hora` e `data_hora_fim` | Ericsson GSM, Vivo VoLTE, Italtel, Huawei NGN, FCDR, 7N, Trópico Oi, AXE, PCL, LEGA, LEGB |
| `_extract_cell_info` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L253) | Tecnologia = `split(';')[0]`; identificador = `regexp_extract('3gpp=([0-9a-fA-F]+);?', 1)`, que gera `''` sem correspondência. Valida a existência da coluna. | DataFrame, coluna e nomes de saída (ou `None`) | DataFrame | `_tecnologia_celula`, `_id_celula_hex`, `tecnologia_celula_*` | Huawei VoLTE TIM, Ericsson VoLTE Vivo |
| `_format_cell_id` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L305) | Decodifica o hexadecimal pelo comprimento. 13 (3G): MCC-MNC-TAC-CI, com `lpad 5` no formato padrão. 16 (4G): `default` → MCC-MNC-eNB(`lpad 7`)-cell(`lpad 3`); `smp_huawei_volte_tim` → MCC-MNC-ECI. 20 (5G): MCC-MNC-gNB(`lpad 8`)-cell(`lpad 4`), com `gnb_id_bits=26`. Outros comprimentos preservam o valor, e `''` vira `NULL`. Usa `concat_ws`, que ignora componentes nulos. | DataFrame, coluna, saída, `gnb_id_bits` e `output_format` | DataFrame | `_id_celula`, `celula_origem`, `celula_destino` | Huawei VoLTE TIM, Ericsson VoLTE Vivo |
| `_extract_numbers` (pandas UDF) | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L84) | Aplica `extract_number` a cada valor do lote. | `pd.Series` | `pd.DataFrame` → struct `(numero_extraido string, extracao_sucesso boolean)` | `numero_*_extraido`, `sucesso_extracao_*` | Todos |
| `extract_number` e auxiliares (`_extract_number`, `_search_number`, `_is_rejected_number`, `_build_patterns`) | [`phone_number_extractor.py`](../src/teleutils/preprocessing/phone_number_extractor.py#L307) | Limpa a entrada, tenta o padrão por comprimento e percorre os fallbacks em ordem. Examina só a primeira ocorrência de cada padrão e aplica o regex de rejeição; veja [`co_numero_origem`](#co_numero_origem). | Valor de entrada | `ExtractionResult(number, success)` | Idem | Todos |
| `add_source_metadata` | [`_extractors_utils.py`](../src/teleutils/core/extractors/_extractors_utils.py#L97) | [META] (seção 2.4). | DataFrame, `cdr_schema`, `operator`, `service`, `cdr_type` | DataFrame sem `__teleutils_source_path` | `esquema`, `prestadora`, `servico`, `tipo_cdr`, `arquivo_origem` | Todos |
| `validate_metadata_arguments` | [`_extractors_utils.py`](../src/teleutils/core/extractors/_extractors_utils.py#L67) | Rejeita metadados que não são string ou só têm espaços. | `operator`, `service`, `cdr_type` | Nenhuma ou exceção | Nenhuma | Todos |
| `resolve_cdr_schema` | [`_schema_utils.py`](../src/teleutils/core/extractors/schemas/_schema_utils.py#L18) | Obtém o contrato pela chave exata. | Catálogo e chave | Contrato | Nenhuma diretamente | Todos |

Funções sem efeito sobre colunas: `is_missing_spark_path` e `spark_error_condition` tratam a entrada ausente, retornando `None` sem escrita. `log_operation` cuida apenas de log. `suppress_spark_loggers` foi removida do módulo.

## Métodos auxiliares em classes

| Nome | Localização | Finalidade | Entradas | Saídas | Colunas impactadas | Fluxos que a utilizam |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| `CDRParquetExtractor.extract_dataframe` / `extract` | [`parquet_extractors.py`](../src/teleutils/core/extractors/parquet_extractors.py#L274) | Leitura, projeção, `fill_char`, metadados, `unique` opcional e remoção de `_tipo_cdr`. `extract` também grava o intermediário em `overwrite`. | Caminho(s), `cdr_schema`, `unique`, metadados (e destino) | DataFrame, caminho ou `None` | Todas as extraídas | 6 Parquet |
| `CDRTextExtractor.extract_dataframe` / `extract` | [`text_extractors.py`](../src/teleutils/core/extractors/text_extractors.py#L257) | Leitura CSV ou texto com `pathGlobFilter`, seleção por índice ou recorte, metadados, filtro e remoção de `_tipo_cdr`. | Pasta, nome/glob, `cdr_schema`, metadados (e destino) | DataFrame, caminho ou `None` | Todas as extraídas | 11 de texto |
| `CDRBaseTransformer.__init__` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L163) | Tenta criar sessão derivada e configurar `TIMESTAMP_NTZ`. Em `TypeError`/`PySparkException`, mantém a sessão recebida se `newSession()` falhar ou a derivada se `conf.set` falhar; desativa a validação. Define `show_traceback` e os literais `MIN_SAFE_DATE` e `__NULL__`. | `spark`, `show_traceback` | Instância | Timestamps e chave | Todos |
| `_validate_timestamp_type` / `_resolve_input` | [`validação`](../src/teleutils/core/transformers/base_transformer.py#L209), [`entrada`](../src/teleutils/core/transformers/base_transformer.py#L238) | A validação verifica `TIMESTAMP_NTZ` na entrada e na escrita, salvo se desativada pelo construtor. `_resolve_input` lê o Parquet ou exige que o DataFrame recebido pertença à sessão efetiva do transformador. | Configuração da sessão, caminho ou DataFrame | Validação ou DataFrame | Nenhuma | Todos |
| `_fill_missing_columns` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L538) | [NUL] | DataFrame | DataFrame | Chaves ausentes de `TARGET_SCHEMA` | Todos |
| `_cast_as_int` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L275) | `coalesce(try_cast(<coluna> as int), valor_padrão)`. Valores nulos, não numéricos ou fora do intervalo de inteiro de 32 bits resultam em `valor_padrão` (padrão `0`; `None` mantém nulo). | Nome da coluna, `output_value` | Coluna inteira | `duracao` (em [DUR]); `_resultado_chamada` (Trópico Oi, AXE); `_tipo_chamada` (Trópico Oi, com `output_value=None`) | Todos (via [DUR]); Trópico Oi; AXE |
| `_format_date_time` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L306) | [DUR] (via `_cast_as_int`), [TS], [FIM] | DataFrame e máscaras | DataFrame | `duracao`, `data_hora`, `data_hora_referencia`, `data_hora_fim` | Todos |
| `_extract_phone_numbers` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L431) | [UDF], [REST] | DataFrame | DataFrame | `numero_*`, `numero_*_extraido`, `sucesso_extracao_*` | Todos; [REST] só em Huawei TIM e Vivo VoLTE |
| `_add_tn_validation_status` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L499) | [AUT] | DataFrame | DataFrame | `autenticacao` | Todos; com origem só em Huawei TIM e Vivo VoLTE |
| `_fill_primary_key_columns` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L574) | [CH] | DataFrame | DataFrame | As 15 colunas da chave | Todos |
| `_add_source_file_reference_date` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L379) | [REF] | DataFrame | DataFrame | `data_referencia_arquivo` | Todos |
| `_apply_standard_pipeline` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L621) | Sequência da seção 2.3. | DataFrame e máscaras | DataFrame | Todas as intermediárias comuns | Todos |
| `_select_transformed_columns` / `_write_parquet` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L671) | [SEL] e escrita particionada. | DataFrame e destino | Parquet | As 39 finais | Todos |

# 8. Ambiguidades

### Nomes originais nos layouts posicionais sem schema nomeado

- **Elemento afetado:** colunas originais de Huawei NGN, Huawei NGN TIM, FCDR Vivo, LEGA, LEGB, 7N, Trópico Oi, AXE e PCL.
- **Ponto de interrupção:** o índice de base 0 ou a posição e largura em `value`.
- **Motivo:** o código não declara os nomes do produtor desses campos. Só PIT e SS8BF têm `StructType` nomeado.
- **Evidências:** `column_indices` e `column_sizes` em `TEXT_DEFAULT_SCHEMAS`.

> ⚠️ Não foi possível determinar esta linhagem com segurança apenas pela análise estática do código. A rastreabilidade para nesses campos na posição física. Não há nome original confirmado.

### Leitura CSV de `value` em AXE e PCL Claro

- **Elemento afetado:** todas as colunas extraídas de `stfc_axe_claro` e `stfc_pcl_claro`.
- **Ponto de interrupção:** o conteúdo efetivo de `value` antes dos recortes.
- **Motivo:** o leitor CSV é usado com `schema="value string"` e `sep=None` (delimitador padrão `,`), `ignoreLeadingWhiteSpace=True` e `ignoreTrailingWhiteSpace=True`.
- **Evidências:** em teste sintético com essas opções, a linha `"   ABC,DEF  GHI"` virou `value = "ABC"`: o texto foi truncado na primeira vírgula e os espaços iniciais foram removidos. Com isso, todas as posições de `substring` se deslocariam. Não se sabe se os arquivos reais contêm vírgulas, aspas ou espaços iniciais.

> ⚠️ O comportamento do leitor está confirmado. A ocorrência com arquivos reais não pode ser determinada estaticamente.

### Tipos físicos das colunas Parquet e comparações implícitas

- **Elemento afetado:**
  - Nokia: `_resultado_chamada` (`cause_for_termination`), comparado a literais inteiros; `_duracao*`, comparadas a `'FFFFFF'`.
  - Ericsson VoLTE Vivo: `_tipo_chamada` e `_resultado_chamada`, comparados a strings.
  - Números de origem e destino, quando não são string.
- **Ponto de interrupção:** o tipo das colunas nos arquivos de origem.
- **Motivo:** o extrator Parquet não faz cast explícito, e `mergeSchema=true` combina os schemas dos arquivos. Se `cause_for_termination` chegar como texto hexadecimal (por exemplo, `'03FF'`), a coerção para inteiro produziria nulo, ou erro sob ANSI, em vez do valor hexadecimal. Um texto como `'0400'` seria lido como 400 decimal.
- **Evidências:** as comparações em `transform_smp_nokia_gsm` e o comentário do código: “a coluna não é decodificada aqui”.

> ⚠️ Não foi possível determinar esta linhagem com segurança apenas pela análise estática do código. A classificação Nokia depende do tipo físico não declarado.

### Comparações de string com inteiro em layouts de texto

Não há ambiguidade remanescente. Em `transform_stfc_tropico_oi`, `_resultado_chamada` e `_tipo_chamada` passam por `_cast_as_int` antes das comparações, que usam literais inteiros. Em `transform_stfc_axe_claro`, `_resultado_chamada` também passa por `_cast_as_int`. Com `try_cast`, texto não numérico não gera erro sob ANSI. Os valores não conversíveis resultam em `0` em `_resultado_chamada` e em nulo em `_tipo_chamada` do Trópico Oi.

### Configuração ANSI efetiva

- **Elemento afetado:**
  - `cast int` dos componentes da duração no Ericsson GSM, na FCDR (`_resultado_chamada`) e no Huawei TIM. [DUR], o Trópico Oi e o AXE usam `try_cast` por meio de `_cast_as_int` e não dependem do ANSI;
  - `getItem(0)` do IMSI Huawei;
  - as comparações de códigos da Nokia e do Vivo, descritas acima.
- **Ponto de interrupção:** o valor de `spark.sql.ansi.enabled` nas sessões de extração e transformação.
- **Motivo:** o código não define essa configuração. A sessão efetiva do transformador depende de `newSession()` e do ponto de falha descrito na seção 1.1; a da extração depende do modo de execução.
- **Evidências:** em PySpark 3.5.5, o padrão local observado foi ANSI desativado. Com ANSI ativado, `from_json('[]').getItem(0)` falhou. `try_element_at`, usado no Vivo e nos metadados, não falha fora dos limites.

### Valores recebidos pela pandas UDF

- **Elemento afetado:** `co_numero_*` e `co_numero_*_original` quando o número de origem não é string, como um inteiro em Parquet.
- **Motivo:** `extract_number` converte a entrada com `str()` para a busca. Em falha, porém, devolve o valor original, e o struct declara `numero_extraido` como string. O código não mostra como Arrow converte um valor não string nesse caso. A representação de nulos (`None` ou `NaN`) também depende da conversão Arrow e pandas.

> ⚠️ Não foi possível determinar esta linhagem com segurança apenas pela análise estática do código.

### Conteúdo dos campos JSON e URIs do Huawei VoLTE TIM

- **Elemento afetado:** números, autenticação, IMSI e célula do Huawei.
- **Motivo:** o código lê apenas o primeiro elemento (`$[0]`, `getItem(0)`) e assume a ordem e a forma dos objetos. A composição real dos arrays, a presença de prefixos nos `tEL-URI` invertidos e a frequência de arrays vazios não podem ser verificadas sem dados.

### Data de referência por arquivo

- **Elemento afetado:** `dt_referencia_arquivo_origem`.
- **Motivo:** o agrupamento é por nome de arquivo. Não é possível determinar estaticamente se há arquivos homônimos em pastas diferentes no mesmo processamento, nem quantas linhas terão data elegível.

### Caminho interno preexistente no Parquet

- **Elementos afetados:** `no_prestadora_cdr` e `no_tipo_cdr` quando inferidos, `no_arquivo_origem` quando usa o caminho e, por consequência, `dt_referencia_arquivo_origem`.
- **Evidência:** o [extrator Parquet](../src/teleutils/core/extractors/parquet_extractors.py#L274) só cria `__teleutils_source_path` se a coluna não existir. O valor já presente no arquivo, portanto, prevalece sobre o caminho fornecido por Spark.
- **Ponto de interrupção:** o schema e os valores dos Parquets reais. Não foi possível determinar apenas pela análise estática se essa coluna está presente nas entradas em produção nem qual caminho ela contém.

### Equivalência entre os modos materializado e direto

- **Elemento afetado:** todas as colunas.
- **Motivo:** as sessões e a fronteira de persistência diferem (seção 1.1). Os resultados dos dois modos não foram comparados por execução.

# Observações da revisão

Nenhuma alteração de código foi feita. As sugestões abaixo são registros para avaliação futura.

## Inconsistências identificadas

1. **Ericsson GSM: `status_chamada` não alimenta o contrato.**
   - **Localização:** `("callPosition", "status_chamada")` em `PARQUET_DEFAULT_SCHEMAS["smp_ericsson_gsm"]`.
   - **Descrição:** a coluna é extraída, mas nenhuma etapa a lê. O nome do contrato é `resultado_chamada`.
   - **Impacto potencial:** `de_resultado_chamada = '__NULL__'` em todos os registros.
   - **Sugestão:** confirmar a intenção e alinhar o nome ou criar a derivação.
2. **Fluxos sem `tipo_chamada`.**
   - **Localização:** Sigma Claro, Huawei NGN TIM e 7N Oi.
   - **Descrição:** nenhuma coluna alimenta `tipo_chamada`.
   - **Impacto potencial:** `no_tipo_chamada = '__NULL__'` e a partição `no_tipo_chamada=__NULL__`.
   - **Sugestão:** definir o valor de domínio ou documentar que o sentinela é esperado.
3. **Huawei NGN TIM sem resultado de chamada.**
   - **Localização:** `TEXT_DEFAULT_SCHEMAS["stfc_huawei_ngn_tim"]`.
   - **Descrição:** o catálogo não mapeia um campo de resultado.
   - **Impacto potencial:** `de_resultado_chamada = '__NULL__'`.
   - **Sugestão:** verificar se o layout fornece o campo.
4. **`CDRTransformer.transform` inutilizável.**
   - **Localização:** [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L490).
   - **Descrição:** procura `transform_<schema>` em `globals()`, mas os transformadores são métodos.
   - **Impacto potencial:** sempre levanta `ValueError`. Não afeta o orquestrador, que usa `getattr`.
   - **Sugestão:** alinhar a resolução ao orquestrador.
5. **Ramos e formatos inalcançáveis.**
   - **Localização:** `transform_smp_ericsson_gsm` (`output_format == "tim"`) e `_format_cell_id` (`smp_ericsson_gsm_tim`, `smp_nokia_algar`).
   - **Descrição:** `"tim"` é rejeitado por `_check_output_format`. Nenhum fluxo chama `_format_cell_id` com os outros dois formatos, e o orquestrador não repassa `output_format`.
   - **Impacto potencial:** código sem efeito observável.
   - **Sugestão:** remover os ramos ou ligá-los de forma explícita.
6. **Mensagem de log de `_fill_missing_columns`.**
   - **Localização:** [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L538).
   - **Descrição:** a mensagem cita `NULL_SENTINEL_VALUE`, mas as colunas são criadas com `F.lit(None)`.
   - **Impacto potencial:** diagnóstico enganoso.
   - **Sugestão:** corrigir o texto.
7. **Colunas finais nunca populadas.**
   - **Localização:** `ip_origem`, `porta_ip_origem`, `ip_destino` e `porta_ip_destino` em `TARGET_SCHEMA`.
   - **Descrição:** nenhum catálogo ou transformador cria essas colunas.
   - **Impacto potencial:** `ed_ip_*` e `nu_porta_ip_*` são sempre `NULL`.
   - **Sugestão:** confirmar se há fonte de dados.
8. **Colunas extraídas sem consumo.**
   - **Localização:**
     - Nokia: `numero_destino_original`, `numero_conectado`, `numero_destino_encaminhamento` e `perfil_prestadora`;
     - PCL: `tecnologia_fornecedor`;
     - Ericsson GSM: `status_chamada`;
     - todos os fluxos: `servico`.
   - **Impacto potencial:** informação disponível é descartada em [SEL].
   - **Sugestão:** avaliar se devem compor o contrato.
9. **Semântica heterogênea de `co_numero_*_original`.**
   - **Localização:** `_numero_*_original` (Huawei TIM e Vivo VoLTE) e os demais fluxos.
   - **Descrição:**
     - Huawei ATS: valor bruto;
     - Huawei IBCF: resultado da regex SIP, que pode ser `''`;
     - Huawei, outros tipos: `__NULL__`;
     - Vivo: texto com `;verstat=...`;
     - demais fluxos: o mesmo valor entregue à UDF, já pré-processado no Nokia.
   - **Impacto potencial:** a mesma coluna tem significados diferentes entre fluxos e tipos de registro.
   - **Sugestão:** definir o contrato esperado do valor “original”.
10. **Taxonomias e fallbacks de resultado divergentes.**
    - **Localização:** seção 4, `de_resultado_chamada`.
    - **Descrição:** os valores não mapeados recebem `unknown`, `Desconexão Prematura`, o código bruto ou `__NULL__`, conforme o fluxo.
    - **Impacto potencial:** comparações entre fornecedores não são diretas.
    - **Sugestão:** consolidar uma taxonomia comum, preservando o código bruto.
11. **Término composto com a data de início.**
    - **Localização:** Ericsson GSM, Vivo VoLTE, AXE e Sigma.
    - **Descrição:** não há data de término. A hora de término é combinada com `_data`.
    - **Impacto potencial:** uma chamada que atravessa a meia-noite pode ter `dh_fim_chamada < dh_chamada`. A ocorrência depende dos dados.
    - **Sugestão:** validar com amostras reais.
12. **Tipo de chamada por exclusão ou constante.**
    - **Localização:** PIT (`BRAEBT` → `Originating`, senão `Terminating`, inclusive nulo) e LEGA/LEGB (`tandem`).
    - **Impacto potencial:** classificação sem evidência por registro.
    - **Sugestão:** confirmar as regras de negócio.
13. **Docstring de `transform_smp_huawei_volte_tim` divergente do código.**
    - **Localização:** [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L835).
    - **Descrição:** a docstring afirma que os números ATS recebem `substr(3, 9999)` antes da inversão, mas o código só inverte os pares. Também afirma que a autenticação vem de `_numero_origem_ats_ibcf` “para os demais registros”, mas o código a restringe a `iBCFRecord`; os demais tipos ficam nulos.
    - **Impacto potencial:** um leitor da docstring esperaria números sem os dois primeiros caracteres e autenticação em outros tipos de registro.
    - **Sugestão:** alinhar a docstring ao código.
14. **Docstring de `transform_smp_ericsson_volte_vivo` divergente do código.**
    - **Localização:** [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L1125).
    - **Descrição:** a docstring cita `getItem(1)` e erro sob ANSI, mas o código usa `try_element_at`, que devolve nulo sem erro.
    - **Impacto potencial:** risco documentado que não existe.
    - **Sugestão:** atualizar a anotação.
15. **Docstring de `_cast_as_int` divergente do uso.**
    - **Localização:** [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L275).
    - **Descrição:** a docstring afirma que o método é usado “apenas por `_format_date_time` para `duracao`”, mas ele também é chamado em `transform_stfc_tropico_oi` (`_resultado_chamada`, `_tipo_chamada`) e `transform_stfc_axe_claro` (`_resultado_chamada`). A docstring de `_add_source_file_reference_date`, antes divergente, agora descreve corretamente o uso no pipeline.
    - **Impacto potencial:** um mantenedor pode alterar o método supondo que só afeta `duracao`, mudando também os resultados do Trópico Oi e do AXE.
    - **Sugestão:** atualizar a anotação de manutenção.
16. **Representação mista de ausência em `co_cgi_*_hex` (Huawei).**
    - **Localização:** `_extract_cell_info`.
    - **Descrição:** sem correspondência da regex, o identificador hexadecimal é `''`, enquanto `co_cgi_*` correspondente é `NULL`.
    - **Impacto potencial:** filtros por `IS NULL` não capturam todos os casos sem célula.
    - **Sugestão:** normalizar `''` para `NULL` ou documentar a diferença no contrato.
17. **AXE e PCL lidos pelo leitor CSV.**
    - **Localização:** `TEXT_DEFAULT_SCHEMAS["stfc_axe_claro"]` e `["stfc_pcl_claro"]`.
    - **Descrição:** com `sep=None`, `value` é truncado na primeira vírgula e perde os espaços iniciais (confirmado em teste sintético).
    - **Impacto potencial:** deslocamento de todos os recortes nas linhas afetadas.
    - **Sugestão:** usar `read_as_text=True` ou desativar o delimitador e o `trim` do leitor, depois de validar com arquivos reais.
18. **`fill_char` do Sigma aplicado a todas as colunas.**
    - **Localização:** `PARQUET_DEFAULT_SCHEMAS["stfc_sigma_claro"]`.
    - **Descrição:** `-+$` é removido também de números, rotas, `format` e `source_file`.
    - **Impacto potencial:** valores legítimos terminados em `-` são alterados.
    - **Sugestão:** confirmar se o preenchimento afeta todos os campos.

## Pontos de atenção para manutenção

- Alterar `TARGET_SCHEMA` muda, ao mesmo tempo, seleção, tipo, nome e ordem das colunas finais, além das colunas criadas por [NUL]. Este documento e as 39 linhas de cada tabela de fluxo devem ser revisados junto com a constante.
- `PRIMARY_KEY_COLUMNS` usa nomes finais, enquanto o DataFrame intermediário usa nomes de origem; `_fill_primary_key_columns` faz o mapeamento. As 15 colunas recebem sentinelas e participam da deduplicação feita fora do transformador.
- Um novo layout exige uma chave em exatamente um dos catálogos e um método `transform_<chave>` em `CDRTransformer`.
- [REST] depende de nomes exatos com sublinhado inicial (`_numero_origem_original`, `_numero_destino_original`). `numero_origem_original` (Nokia) não tem esse efeito.
- `_tipo_cdr`, quando mapeada, prevalece sobre `cdr_type` e sobre o caminho, inclusive quando nula.
- No Huawei, a separação ATS e IBCF depende dos literais `aTSRecord` e `iBCFRecord` em `tipo_cdr`. Os papéis dependem de `oRIGINATING-ROLE` e `tERMINATING-ROLE` em `tipo_chamada`.
- No Nokia, o MNC depende de `prestadora` exatamente igual a `claro` ou `algar`. Outros valores, inclusive com maiúsculas, anulam as células.
- No Nokia, a escolha do início com `coalesce` atua sobre o texto bruto. Um valor de alocação não nulo e inválido não recorre à referência.
- `_concat_or_null` e `concat_ws` têm semânticas opostas para nulos. A primeira é usada nas composições GSM e nas datas; a segunda, no Sigma e em `_format_cell_id`.
- Os filtros de registro de texto (`lines_to_keep`) são aplicados depois de [META]. A validação dos metadados inferidos considera também as linhas descartadas pelo filtro.
- O extrator Parquet suporta `unique=True`, mas o orquestrador não o repassa e o extrator de texto não o oferece.
- A partição final depende de `no_tipo_chamada`. O sentinela `__NULL__` vira diretório de partição.

## Possíveis melhorias

Estas sugestões não foram implementadas:

- testes que comparem as 39 colunas finais por fluxo com `TARGET_SCHEMA`;
- testes de integração por fluxo para datas, sentinelas, metadados, data de referência e partição;
- casts explícitos antes das comparações de códigos (Nokia, Vivo; o Trópico Oi e o AXE já usam `_cast_as_int`), `try_cast` nos componentes da duração do Ericsson GSM e uma definição explícita do comportamento esperado sob ANSI;
- leitura de AXE e PCL como texto puro;
- mapeamento de `status_chamada` e definição de `tipo_chamada` e `resultado_chamada` nos fluxos que hoje recebem `__NULL__`;
- documentação externa dos layouts posicionais completos;
- correção ou remoção de `CDRTransformer.transform` e dos ramos inalcançáveis de `output_format`;
- alinhamento das docstrings indicadas nos itens 13 a 15 (o item 15 refere-se a `_cast_as_int`).

# 10. Validação de cobertura
**Revisão de 15/12/2026:** a atualização inicial considerou o diff `19214ab`..`1dc9485` em `src/` (17 fluxos e 39 colunas finais inalterados). Após a auditoria, foram conferidos no código e ajustados os caminhos de término nulo, os tipos intermediários da resposta SIP, o tipo de chamada em AXE/PCL, a origem e validação dos metadados e as exceções à validação da sessão. A revisão seguinte detalhou a seleção de candidatos da UDF e distinguiu o diagnóstico no log da mensagem impressa pelo ETL. A verificação foi estática; os testes sintéticos citados abaixo são anteriores a esta revisão e não foram reexecutados.


**Lista independente de colunas finais:** os 39 nomes de `TARGET_SCHEMA`, na seção 2.2. Cada coluna aparece uma vez na seção 2.2, uma vez na seção 5, uma vez em cada uma das 17 tabelas de fluxo (663 linhas) e uma vez como subtítulo na seção 4.

| Fluxo | Colunas esperadas | Linhas documentadas | Origem no layout | Derivadas | Metadados | Constantes | Sem origem |
| :-- | --: | --: | --: | --: | --: | --: | --: |
| `smp_ericsson_gsm` | 39 | 39 | 16 | 5 | 4 | 0 | 14 |
| `smp_nokia_gsm` | 39 | 39 | 18 | 5 | 4 | 0 | 12 |
| `smp_huawei_volte_tim` | 39 | 39 | 26 | 5 | 3 | 0 | 5 |
| `smp_ericsson_volte_vivo` | 39 | 39 | 24 | 5 | 3 | 0 | 7 |
| `stfc_italtel_ngn_tim` | 39 | 39 | 11 | 6 | 4 | 0 | 18 |
| `stfc_sigma_claro` | 39 | 39 | 12 | 5 | 2 | 0 | 20 |
| `stfc_huawei_ngn` | 39 | 39 | 12 | 5 | 4 | 0 | 18 |
| `stfc_huawei_ngn_tim` | 39 | 39 | 9 | 5 | 4 | 0 | 21 |
| `stfc_fcdr_vivo` | 39 | 39 | 11 | 6 | 3 | 0 | 19 |
| `stfc_7n_oi` | 39 | 39 | 9 | 6 | 4 | 0 | 20 |
| `stfc_tropico_oi` | 39 | 39 | 10 | 6 | 4 | 0 | 19 |
| `stfc_axe_claro` | 39 | 39 | 11 | 5 | 4 | 0 | 19 |
| `stfc_pcl_claro` | 39 | 39 | 11 | 6 | 4 | 0 | 18 |
| `stfc_tropico_lega_claro` | 39 | 39 | 11 | 5 | 4 | 1 | 18 |
| `stfc_tropico_legb_claro` | 39 | 39 | 11 | 5 | 4 | 1 | 18 |
| `stfc_pit_claro` | 39 | 39 | 11 | 5 | 4 | 0 | 19 |
| `stfc_ss8bf_claro` | 39 | 39 | 11 | 6 | 4 | 0 | 18 |

Legenda das categorias:

- **Origem no layout:** coluna obtida de campos do arquivo, por cópia ou transformação.
- **Derivada:** calculada pelo pipeline a partir de colunas do layout. Inclui os quatro resultados da UDF, `dt_referencia_arquivo_origem` e, quando não há campo de término, `dh_fim_chamada`.
- **Metadado:** argumento, caminho ou chave do schema.
- **Constante:** literal de domínio.
- **Sem origem:** a coluna é criada nula; o valor final é `NULL`, `__NULL__` ou `MIN_SAFE_DATE`.

A contagem não indica quantas linhas terão valores não nulos.

**Confirmado por análise estática do código:**

- a lista de 39 colunas e os tipos;
- a existência de `transform_<chave>` para as 17 chaves;
- as origens extraídas de cada fluxo. As tabelas foram geradas importando `TARGET_SCHEMA`, `PRIMARY_KEY_COLUMNS` e os catálogos do pacote, então nomes, índices e larguras originais vêm do código;
- as transformações, as condições, as tabelas de códigos, o pipeline comum e a etapa final.

**Confirmado por teste sintético (PySpark 3.5.5, sem dados reais):**

- o truncamento e o `trim` de `value` pelo leitor CSV (AXE e PCL);
- a leitura de campos CSV vazios e só com espaços como `NULL`;
- `concat_ws` de nulos produzindo `''`;
- `getItem(0)` em array vazio produzindo nulo sem ANSI e erro com ANSI;
- a coerção string × inteiro sem ANSI e o erro com ANSI (verificação anterior à introdução de `_cast_as_int` no Trópico Oi; hoje relevante apenas para as comparações da Nokia e do Vivo);

**Depende de dados reais ou execução (não confirmado):**

- os tipos físicos e o conteúdo dos campos de origem;
- a configuração ANSI efetiva em produção;
- a conversão de valores não string pela UDF;
- a presença de vírgulas e espaços iniciais nos arquivos AXE e PCL;
- o significado semântico das posições sem nome;
- a equivalência entre os modos materializado e direto.

**Lacunas remanescentes:**

- Nenhuma coluna final ficou sem documentação em nenhum fluxo.
- Nos fluxos Parquet e nos CSV com `StructType` (PIT e SS8BF), a rastreabilidade chega ao nome original.
- Nos demais fluxos de texto, a rastreabilidade termina na posição física do campo (seção 8).
