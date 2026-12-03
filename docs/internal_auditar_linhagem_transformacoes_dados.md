# Relatório de Auditoria da Documentação de Linhagem de Dados

## 1. Resumo executivo

**Resultado: Aprovada com ressalvas.** A [documentação auditada](teleutils_linhagem_transformacoes_dados.md) cobre as 39 colunas finais nos 17 layouts. Os três achados pendentes sobre números originais, CGI e IMSI foram resolvidos, e a revisão estática não identificou nova divergência. As ressalvas dizem respeito aos dados reais e à execução do Spark, não a colunas sem cobertura.

| Classificação por coluna final | Quantidade |
| :-- | --: |
| Total | 39 |
| Confirmadas | 39 |
| Parcialmente corretas | 0 |
| Incorretas | 0 |
| Não documentadas | 0 |
| Ambíguas como classificação documental | 0 |

O escopo começa nos arquivos de origem e termina na escrita do dataset Parquet; exclui `robocalls` e a carga posterior. A revisão retomou os catálogos, extratores, transformadores, auxiliares, `TARGET_SCHEMA` e orquestrador antes de comparar a versão atual da documentação. A checagem estrutural verifica as **663 linhas de mapeamento** na ordem do contrato; presença e ordem não demonstram correção semântica. O status reflete o achado mais grave por coluna, não necessariamente em todos os layouts. A seção 8 separa as limitações de execução dos achados estáticos.

## 2. Cobertura das colunas finais

| Coluna final | Status | Resultado da auditoria |
| :-- | :-- | :-- |
| `co_referencia` | Confirmada | Referência do layout; no SS8BF, substring de `record_id` via `_referencia`; sentinela de chave. |
| `co_referencia_sip` | Confirmada | Identificadores IMS Huawei/Vivo e recorte de largura fixa no PCL; sentinela quando ausente. |
| `dh_referencia` | Confirmada | Referência direta nos layouts que a fornecem; máscara própria no Italtel; recorte de `_referencia` no SS8BF. |
| `dh_chamada` | Confirmada | Início composto, escolhido ou recortado e convertido com a máscara do layout; normalização pelo limite mínimo. |
| `dh_fim_chamada` | Confirmada | A falta de campo de término é distinguida da falta de linhagem: término nulo usa início normalizado + duração; não nulo e inválido recebe `MIN_SAFE_DATE`. |
| `qt_duracao_segundos` | Confirmada | Ericsson GSM converte `HH:mm:ss`; Nokia aplica precedência; cast inteiro e zero no pipeline comum. |
| `co_numero_origem` | Confirmada | A origem Huawei ATS inverte pares sem recorte; a entrada Vivo vem do primeiro trecho de `try_element_at`, antes da restauração. |
| `ic_numero_origem_valido` | Confirmada | Recebe o indicador do struct da UDF, com a mesma entrada pré-processada de `co_numero_origem`. |
| `co_numero_origem_original` | Confirmada | No Huawei, ATS restaura o bruto, IBCF restaura o resultado da regex SIP e outros tipos recebem o sentinela; no Vivo, restaura o texto completo. |
| `co_numero_destino` | Confirmada | O destino Huawei ATS inverte pares diretamente no valor, sem recorte, antes da UDF. |
| `ic_numero_destino_valido` | Confirmada | Recebe o indicador do struct da UDF, com a mesma entrada pré-processada de `co_numero_destino`. |
| `co_numero_destino_original` | Confirmada | A documentação separa os três ramos Huawei e explicita a escolha Nokia controlada por `FORW`, sem restauração nesse layout. |
| `de_resultado_chamada` | Confirmada | Classificação conforme layout; `status_chamada` Ericsson GSM não é a fonte de `resultado_chamada`. |
| `co_resposta_sip` | Confirmada | Huawei VoLTE TIM deriva o inteiro quando `>= 200`; Huawei NGN e Trópico Claro fornecem o código; cast final para string. |
| `no_autenticacao` | Confirmada | Huawei separa ATS, IBCF, outros tipos e captura vazia. Vivo usa `try_element_at` de base 1 para o segundo trecho. |
| `no_prestadora_cdr` | Confirmada | `operator` prevalece; caso contrário, segmento `-4` decodificado. |
| `co_rota_entrada` | Confirmada | Rota selecionada ou recortada conforme o layout; sentinela de chave. |
| `co_rota_saida` | Confirmada | Rota selecionada ou recortada conforme o layout; sentinela de chave. |
| `co_bilhetador` | Confirmada | Campo ou posição mapeada; sentinela de chave. |
| `co_cgi_origem` | Confirmada | Composição GSM com truncamento; no VoLTE, `concat_ws` ignora componentes nulos e pode produzir identificador parcial. |
| `co_cgi_origem_hex` | Confirmada | Extração da informação de rede por papel Huawei ou campo hexadecimal Vivo. |
| `no_tecnologia_celula_origem` | Confirmada | Primeiro trecho da informação de rede; condicionado pelo papel no Huawei. |
| `co_imei_origem` | Confirmada | Composição Ericsson GSM, cópia Nokia, filtro Huawei ou remoção de hífen Vivo. |
| `co_imsi_origem` | Confirmada | O Huawei documenta `_imsi_parsed`, o filtro de tipo, o papel de origem e o risco do acesso a array vazio sob ANSI. |
| `ed_ip_origem` | Confirmada | Nula nos fluxos dos catálogos padrão. |
| `nu_porta_ip_origem` | Confirmada | Nula nos fluxos padrão; cast inteiro. |
| `co_cgi_destino` | Confirmada | A ficha comum de `_format_cell_id` também registra o tratamento de componentes nulos na decodificação VoLTE de destino. |
| `co_cgi_destino_hex` | Confirmada | Extração da informação de rede por papel Huawei ou campo hexadecimal Vivo. |
| `no_tecnologia_celula_destino` | Confirmada | Primeiro trecho da informação de rede; condicionado pelo papel no Huawei. |
| `co_imei_destino` | Confirmada | Composição Ericsson GSM, cópia Nokia, filtro Huawei ou remoção de hífen Vivo. |
| `co_imsi_destino` | Confirmada | O Huawei reutiliza `_imsi_parsed` → `_imsi`, com atribuição condicionada ao papel de destino. |
| `ed_ip_destino` | Confirmada | Nula nos fluxos dos catálogos padrão. |
| `nu_porta_ip_destino` | Confirmada | Nula nos fluxos padrão; cast inteiro. |
| `de_agente_usuario` | Confirmada | `user-Agent-Value` no Huawei VoLTE TIM; sem fonte nos demais catálogos padrão. |
| `co_esquema_extracao` | Confirmada | Literal `cdr_schema` acrescentado pelo extrator. |
| `no_tipo_cdr` | Confirmada | Cópia de `_tipo_cdr` quando existe, inclusive nula; caso contrário argumento ou segmento `-2`. |
| `no_arquivo_origem` | Confirmada | `source_filename` no Vivo, `source_file` com limpeza no Sigma, ou nome decodificado; fallback nominal somente para nulos. |
| `dt_referencia_arquivo_origem` | Confirmada | Agregação, desempate e junção corretos; o resumo distingue a referência bruta Nokia da coluna final `dh_referencia`. |
| `no_tipo_chamada` | Confirmada | Cópia, classificação ou constante; sentinela de chave e coluna de partição. |

## 3. Divergências encontradas

Não foram identificadas divergências pendentes. Os três achados da revisão anterior foram reavaliados abaixo.

### 3.1 `co_numero_origem_original` e `co_numero_destino_original`

**Classificação: confirmada.** A [observação 9](teleutils_linhagem_transformacoes_dados.md#inconsistências-identificadas) agora distingue ATS, IBCF e outros tipos, inclusive nulo.

**Código e linhagem:** [`transform_smp_huawei_volte_tim`](../src/teleutils/core/transformers/transformers.py#L909) só calcula o número por regex SIP quando `tipo_cdr == 'iBCFRecord'`. O [auxiliar de números](../src/teleutils/core/transformers/base_transformer.py#L354) restaura os valores antes do preenchimento da chave.

```text
recordType → _tipo_cdr → tipo_cdr
ATS  → tEL-URI da origem / _numero_destino_ats brutos
IBCF → sIP-URI da origem / _numero_destino_ibcf → regex SIP
Outro tipo (inclusive nulo) → NULL
→ _numero_*_original → restauração em numero_* após a UDF
→ cast string e preenchimento de chave → aliases co_numero_*_original
```

Nos tipos diferentes de ATS e IBCF, os originais finais recebem `__NULL__`. No IBCF, a falta de correspondência na regex sobre texto não nulo produz string vazia, que o preenchimento da chave preserva.

### 3.2 `co_cgi_origem` e `co_cgi_destino`

**Classificação: confirmada.** A [ficha de `_format_cell_id`](teleutils_linhagem_transformacoes_dados.md#_format_cell_id) informa que `concat_ws` omite componentes nulos e que isso vale para os dois lados nos dois fluxos VoLTE.

**Código e linhagem:** [Huawei VoLTE TIM](../src/teleutils/core/transformers/transformers.py#L994) alimenta `_format_cell_id` com o hexadecimal extraído e atribui `_id_celula` pelo papel do nó. [Ericsson VoLTE Vivo](../src/teleutils/core/transformers/transformers.py#L1223) alimenta o auxiliar com os campos hexadecimais mapeados de cada lado.

```text
accessNetworkInformation ou firstCallingLocInf/firstCalledLocInfo
→ identificador hexadecimal → _format_cell_id
→ comprimento reconhecido: substring + conv + casts e concat_ws('-')
→ celula_origem/celula_destino → cast string e aliases finais
```

Se a conversão retornar nulo e houver outros componentes, o identificador pode ficar parcial. Isso é diferente da composição GSM, que exige todos os componentes. O comportamento efetivo da conversão depende dos dados e da sessão.

### 3.3 `co_imsi_origem` e `co_imsi_destino`

**Classificação: confirmada.** A [tabela Huawei e a nota do layout](teleutils_linhagem_transformacoes_dados.md#33-transform_smp_huawei_volte_tim) registram o acesso ao primeiro elemento, a coluna intermediária, seu descarte e o risco sob ANSI.

**Código e linhagem:** o [parser Huawei](../src/teleutils/core/transformers/transformers.py#L1005) não usa `try_element_at`. O acesso de base zero acontece antes da verificação de `info_type` e não tem guarda de comprimento.

```text
list-of-subscription-ID → _info_imsi → from_json(array<struct>)
→ getItem(0) → _imsi_parsed
→ info_type == 'eND-USER-IMSI' → _imsi = info_value
→ role-of-Node / tipo_chamada → imsi_origem ou imsi_destino
→ cast string e aliases finais
```

Um array vazio pode gerar erro de índice quando a expressão for avaliada com ANSI ativado. A tolerância de `try_element_at` do Vivo não se aplica a esse acesso. A ocorrência com CDRs reais não foi verificada.

## 4. Transformações omitidas ou incompletas

| Grupo | Resultado |
| :-- | :-- |
| Restauração e valores nulos | Nenhuma omissão identificada nos ramos Huawei ATS, IBCF e demais tipos. |
| Concatenação | A composição VoLTE está distinguida da composição GSM quanto a componentes nulos. |
| Acesso a array | O uso de `getItem(0)` sem guarda, a intermediária e o risco sob ANSI estão descritos. |
| Cast e projeção | Os 39 pares e tipos estão presentes; conversão de tipo e renomeação são tratadas separadamente. |

## 5. Funções auxiliares

| Função ou grupo | Localização | Status da documentação | Problema |
| :-- | :-- | :-- | :-- |
| `_prepare_config`, `_create_components`, `_execute_item`, `_resolve_operations` | [config.py](../src/teleutils/core/orchestrators/config.py), [etl.py](../src/teleutils/core/orchestrators/etl.py) | Confirmada para o fluxo principal | O documento distingue a última barra do caminho e o filtro aplicado somente ao componente final. |
| `resolve_cdr_schema`, `CDRTextSchema`, `CDRParquetSchema` | [schemas](../src/teleutils/core/extractors/schemas/) | Confirmada | Catálogos e validação da chave distinguem posição, largura e mapeamento nominal. |
| `extract_dataframe`, `extract` | [parquet_extractors.py](../src/teleutils/core/extractors/parquet_extractors.py), [text_extractors.py](../src/teleutils/core/extractors/text_extractors.py) | Confirmada no caminho nominal | A seleção de arquivos usa `pathGlobFilter` no texto. `read_text_with_source` não pertence à implementação atual. |
| `is_missing_spark_path`, `spark_error_condition` | [_extractors_utils.py](../src/teleutils/core/extractors/_extractors_utils.py) | Confirmada | A documentação agora registra as condições estruturadas de erro e a sondagem CSV com leitor texto antes do retorno por ausência. |
| `add_source_metadata`, `validate_metadata_arguments` | [_extractors_utils.py](../src/teleutils/core/extractors/_extractors_utils.py) | Confirmada na regra comum | A precedência de `_tipo_cdr`, inclusive quando nula, é consistente com o uso posterior de `tipo_cdr`. |
| `_null_if_blank`, `_concat_or_null`, `_build_composite_column`, `_concat_date_time` | [transformers.py](../src/teleutils/core/transformers/transformers.py) | Confirmada | Branco vira nulo; o conteúdo não vazio não é substituído pelo `trim`. O efeito de truncamento de `lpad` foi documentado. |
| `_extract_cell_info`, `_format_cell_id` | [transformers.py](../src/teleutils/core/transformers/transformers.py) | Confirmada | Tecnologia, regex, comprimento e formatos estão documentados, inclusive a concatenação que ignora nulos. |
| `_check_output_format`, `CDRTransformer.transform` | [transformers.py](../src/teleutils/core/transformers/transformers.py) | Confirmada | `tim` é rejeitado antes do ramo Ericsson GSM; o método genérico procura globais, ao contrário da resolução por instância no ETL. |
| `_extract_numbers`, `extract_number`, `_search_number`, `_extract_number`, `_is_rejected_number` | [base_transformer.py](../src/teleutils/core/transformers/base_transformer.py), [phone_number_extractor.py](../src/teleutils/preprocessing/phone_number_extractor.py) | Confirmada para a UDF e a regra comum | Sem número válido, mantém o valor recebido; entrada falsy usa sentinela própria. Isso não substitui a restauração das colunas originais. |
| `_resolve_input`, `_validate_timestamp_type` | [base_transformer.py](../src/teleutils/core/transformers/base_transformer.py) | Confirmada | Sessões com o mesmo `SparkContext` não bastam; a identidade da sessão é exigida no caminho direto. |
| `_fill_missing_columns`, `_format_date_time`, `_extract_phone_numbers`, `_add_tn_validation_status`, `_fill_primary_key_columns` | [base_transformer.py](../src/teleutils/core/transformers/base_transformer.py) | Confirmada nas operações comuns | O cast da chave antecede o `coalesce`; restauração, preenchimento do término e classificação dos prefixos estão descritos. |
| `_apply_standard_pipeline`, `_add_source_file_reference_date` | [base_transformer.py](../src/teleutils/core/transformers/base_transformer.py) | Confirmada para a sequência executável | A docstring do código sobre uso explícito está desatualizada; a documentação auditada já registra essa divergência. |
| `_select_transformed_columns`, `_write_parquet` | [base_transformer.py](../src/teleutils/core/transformers/base_transformer.py) | Confirmada | Diferenciar contrato lógico do schema físico dos arquivos componentes da partição. |

## 6. Auditoria da etapa final

[`_select_transformed_columns`](../src/teleutils/core/transformers/base_transformer.py#L588) aplica o cast e o alias na ordem de [`TARGET_SCHEMA`](../src/teleutils/_config.py). A projeção exclui o restante, incluindo `servico`, `status_chamada` e auxiliares. [`_write_parquet`](../src/teleutils/core/transformers/base_transformer.py#L615) verifica `TIMESTAMP_NTZ` e grava em `overwrite` com `partitionBy("no_tipo_chamada")`. As 39 colunas são do contrato lógico do dataset, não 39 campos físicos no corpo de cada arquivo: a partição é representada pelo caminho. A ordem auditada é a da projeção, não uma garantia de ordem de colunas após releitura externa. “Sim” refere-se ao cast e alias, não às regras anteriores.

| Coluna anterior | Operação identificada | Coluna final | Documentação correta? |
| :-- | :-- | :-- | :-- |
| `referencia` | cast string + alias | `co_referencia` | Sim |
| `referencia_sip` | cast string + alias | `co_referencia_sip` | Sim |
| `data_hora_referencia` | cast timestamp_ntz + alias | `dh_referencia` | Sim |
| `data_hora` | cast timestamp_ntz + alias | `dh_chamada` | Sim |
| `data_hora_fim` | cast timestamp_ntz + alias | `dh_fim_chamada` | Sim |
| `duracao` | cast integer + alias | `qt_duracao_segundos` | Sim |
| `numero_origem_extraido` | cast string + alias | `co_numero_origem` | Sim |
| `sucesso_extracao_origem` | cast boolean + alias | `ic_numero_origem_valido` | Sim |
| `numero_origem` | cast string + alias | `co_numero_origem_original` | Sim |
| `numero_destino_extraido` | cast string + alias | `co_numero_destino` | Sim |
| `sucesso_extracao_destino` | cast boolean + alias | `ic_numero_destino_valido` | Sim |
| `numero_destino` | cast string + alias | `co_numero_destino_original` | Sim |
| `resultado_chamada` | cast string + alias | `de_resultado_chamada` | Sim |
| `codigo_resposta_sip` | cast string + alias | `co_resposta_sip` | Sim |
| `autenticacao` | cast string + alias | `no_autenticacao` | Sim |
| `prestadora` | cast string + alias | `no_prestadora_cdr` | Sim |
| `rota_entrada` | cast string + alias | `co_rota_entrada` | Sim |
| `rota_saida` | cast string + alias | `co_rota_saida` | Sim |
| `bilhetador` | cast string + alias | `co_bilhetador` | Sim |
| `celula_origem` | cast string + alias | `co_cgi_origem` | Sim |
| `celula_origem_hex` | cast string + alias | `co_cgi_origem_hex` | Sim |
| `tecnologia_celula_origem` | cast string + alias | `no_tecnologia_celula_origem` | Sim |
| `imei_origem` | cast string + alias | `co_imei_origem` | Sim |
| `imsi_origem` | cast string + alias | `co_imsi_origem` | Sim |
| `ip_origem` | cast string + alias | `ed_ip_origem` | Sim |
| `porta_ip_origem` | cast integer + alias | `nu_porta_ip_origem` | Sim |
| `celula_destino` | cast string + alias | `co_cgi_destino` | Sim |
| `celula_destino_hex` | cast string + alias | `co_cgi_destino_hex` | Sim |
| `tecnologia_celula_destino` | cast string + alias | `no_tecnologia_celula_destino` | Sim |
| `imei_destino` | cast string + alias | `co_imei_destino` | Sim |
| `imsi_destino` | cast string + alias | `co_imsi_destino` | Sim |
| `ip_destino` | cast string + alias | `ed_ip_destino` | Sim |
| `porta_ip_destino` | cast integer + alias | `nu_porta_ip_destino` | Sim |
| `agente_usuario` | cast string + alias | `de_agente_usuario` | Sim |
| `esquema` | cast string + alias | `co_esquema_extracao` | Sim |
| `tipo_cdr` | cast string + alias | `no_tipo_cdr` | Sim |
| `arquivo_origem` | cast string + alias | `no_arquivo_origem` | Sim |
| `data_referencia_arquivo` | cast date + alias | `dt_referencia_arquivo_origem` | Sim |
| `tipo_chamada` | cast string + alias; particionamento na escrita | `no_tipo_chamada` | Sim |

## 7. Múltiplos caminhos

- **Materializado:** `run_etl` extrai na sessão do chamador, escreve Parquet intermediário sem partição e o transformador lê na sua sessão isolada. **Direto:** `materialize_intermediate=False` usa a sessão do transformador desde a extração e entrega o DataFrame diretamente; a validação de metadados pode executar `collect` antes da escrita. Os mesmos métodos são chamados, mas a diferença de sessão e a fronteira de persistência não garantem equivalência.
- **Origem de texto:** `source_folder` e nome/glob chegam separados; os leitores CSV e texto usam `_metadata.file_path`. 7N e Trópico Oi usam texto; AXE e PCL recortam `value` do CSV. **Origem Parquet:** o leitor recebe o caminho combinado no ETL, preserva a coluna interna de caminho quando já existe ou usa `input_file_name()`. A deduplicação opcional do extrator Parquet ocorre antes da remoção de `_tipo_cdr`; o ETL não a ativa.
- **Metadados:** `_tipo_cdr` prevalece mesmo se nula; fora desse ramo, argumentos explícitos prevalecem sobre os diretórios. `arquivo_origem` preserva o valor não nulo do mapeamento Vivo/Sigma. O agrupamento da data usa esse valor, não o caminho completo; nomes iguais no mesmo item podem compartilhar a data.
- **Variações VoLTE:** a origem SIP dos números originais Huawei é exclusiva do IBCF. Huawei extrai o identificador de célula da informação de rede e o atribui conforme o papel; Vivo parte de campos hexadecimais distintos. O IMSI Huawei usa acesso direto ao array; a separação de número e autenticação no Vivo usa acesso tolerante.

## 8. Ambiguidades e limites

| Elemento | Ponto e evidência que limitam o rastreamento | Como documentar |
| :-- | :-- | :-- |
| Campos posicionais | O catálogo dá índices/larguras; fora dos schemas nomeados, o código não fornece os nomes do produtor. | Identificar posição e largura; não inferir nomes. |
| AXE/PCL e delimitadores em linhas fixas | O layout recorta `value` depois do leitor CSV; não há amostra de todas as combinações de aspas e separadores. | Descrever as opções do leitor e tratar o comportamento com arquivos reais como não verificado. |
| Tipos físicos, Nokia, casts, pandas/Arrow | Catálogos e operadores fixam dependências, mas não determinam tipo e conteúdo de cada partição nem a configuração efetiva da sessão. | Separar operações estáticas de eventuais erros de cast, coerção ANSI e representação de nulos recebidos pela UDF. Não estender essa ressalva ao índice Vivo implementado com `try_element_at`. |
| Huawei JSON e URIs | O código indica campos, primeiro elemento e regex, mas não confirma a composição ou frequência de prefixos em produção, nem a ocorrência de arrays vazios. | Registrar a inversão de pares sem presumir o formato dos dados reais; distinguir JSON por caminho e acesso direto ao array tipado. |
| Data por arquivo | O agrupamento é confirmado; existência de nomes repetidos, chaves vazias, datas elegíveis e duplicatas depende da entrada. | Não afirmar unicidade por caminho físico nem data preenchida em todas as linhas. |
| Equivalência dos modos | Sessões e fronteiras de execução distintas estão comprovadas no orquestrador; resultados reais não foram comparados nesta auditoria. | Descrever os dois modos sem garantir paridade. |

## 9. Problemas metodológicos

- Não há coluna omitida. Ter uma linha por coluna, porém, não demonstra que o ramo ou sua expressão estejam atualizados.
- A observação dos números originais Huawei está alinhada com os ramos das tabelas locais. A ficha de `_format_cell_id` e a tabela de IMSI registram as operações indiretas e intermediárias que faltavam.
- Não foi identificado erro de associação por semelhança de nomes nos pares finais. Cast e alias são tratados separadamente.

## 10. Itens confirmados

- Seis layouts Parquet e onze texto chegam a `_apply_standard_pipeline` e `_write_parquet`; LEGA e LEGB compartilham o método de transformação, mas usam mapeamentos distintos.
- **Correções anteriores confirmadas:** Huawei ATS sem recorte antes da UDF; autenticação Huawei separada por tipo e com captura vazia tratada; autenticação e número Vivo via `try_element_at`; término derivado de início e duração; truncamento de componentes via `lpad`; dependência `FORW` e seleção da referência bruta no Nokia. A separação pasta/glob e o tratamento de entrada ausente também estão documentados.
- **Correções desta rodada confirmadas:** restauração SIP restrita ao IBCF, possibilidade de CGI VoLTE parcial e intermediária do IMSI Huawei com ressalva de acesso a array vazio sob ANSI.
- As origens de `source_filename`/`source_file` e a precedência `_tipo_cdr → tipo_cdr` continuam corretas. No Vivo, a nota de manutenção distingue a docstring desatualizada da expressão executável.
- O modo diário mantém todas as linhas pelo `left join`, inclusive linhas com timestamp não elegível cujo grupo tem uma referência; desempate pela data mais recente; ausência de candidato produz nulo.
- Confirmados 39 nomes e tipos, cast mais alias, descarte de colunas fora do contrato, 15 componentes de chave tratados pelo pipeline e `overwrite` particionado.

## Checklist final

### Cobertura

- [x] As 39 colunas finais foram identificadas, comparadas com a documentação e classificadas.
- [x] A cobertura dos 17 layouts e a etapa final de projeção e escrita foram verificadas.

### Linhagem

- [x] As funções principais e auxiliares relevantes foram verificadas.
- [x] As origens, colunas extraídas, intermediárias, transformações, renomeações, casts e condições que sustentam os achados foram conferidos no código.
- [x] Os dois modos de execução e os caminhos alternativos foram distinguidos.

### Documentação

- [x] Nenhuma relação foi assumida apenas pelo nome.
- [x] As ambiguidades de dados, ambiente e formatos foram registradas.
- [ ] Validação com CDRs reais e execução exaustiva dos ramos e das configurações (fora da análise estática realizada).
