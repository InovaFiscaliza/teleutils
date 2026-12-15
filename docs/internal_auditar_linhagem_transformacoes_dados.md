# Relatório de Auditoria da Documentação de Linhagem de Dados

## 1. Resumo executivo

**Resultado: Aprovada com ressalvas.** Em 15/12/2026, foi reavaliada a [versão de trabalho da documentação de linhagem](teleutils_linhagem_transformacoes_dados.md) contra o código da revisão `1dc9485`. As 39 colunas estão presentes nos 17 layouts. Os achados anteriores sobre término nulo, resposta SIP, tipo de chamada, metadados e sessão foram resolvidos. Restam uma lacuna na descrição da seleção de números pela UDF e uma imprecisão transversal sobre a saída de diagnóstico do ETL.

| Classificação por coluna final | Quantidade |
| :-- | --: |
| Total | 39 |
| Confirmadas | 35 |
| Parcialmente corretas | 4 |
| Incorretas | 0 |
| Não documentadas | 0 |
| Ambíguas como classificação documental | 0 |

O status corresponde ao achado mais grave da linhagem de cada coluna, não a todos os seus caminhos. **Confirmada** significa que não foi encontrada divergência nos aspectos examinados. A imprecisão sobre diagnóstico não afeta valores nem tipos e não entra na contagem por coluna.

### Escopo e método

A auditoria partiu do código, excluindo `robocalls`, e só depois comparou a documentação: [contrato](../src/teleutils/_config.py#L118), [gravação](../src/teleutils/core/transformers/base_transformer.py#L698), catálogos de [Parquet](../src/teleutils/core/extractors/schemas/parquet.py#L113) e [texto](../src/teleutils/core/extractors/schemas/text.py#L194), [extratores](../src/teleutils/core/extractors/), [metadados](../src/teleutils/core/extractors/_extractors_utils.py#L97), [transformadores](../src/teleutils/core/transformers/transformers.py#L434), [extração telefônica](../src/teleutils/preprocessing/phone_number_extractor.py#L307), [orquestração](../src/teleutils/core/orchestrators/etl.py#L503) e [preparação da configuração](../src/teleutils/core/orchestrators/config.py#L457). O carregamento no Trino é posterior à fronteira auditada; ele consome o Parquet já transformado.

Foram inspecionadas as expressões executáveis dos métodos, os auxiliares e o contrato. A comparação automatizada conferiu a cobertura e os mapeamentos nominais/posicionais contra os catálogos; foram inspecionados também os literais e máscaras por fluxo. Isso **não prova a correção semântica integral das 663 linhas**. Uma verificação sintética em Python puro confirmou o comportamento da primeira ocorrência em `_extract_number`. Não foram executados testes Spark nem usados CDRs reais; os testes Spark mencionados no documento auditado não foram reproduzidos.

### Reconstrução independente do pipeline

1. O catálogo define a projeção de campos de origem para nomes extraídos. Parquet cria campos mapeados ausentes como nulo string; texto seleciona índices ou recorta `value`. Os metadados são adicionados antes dos filtros de texto.
2. O transformador do layout constrói e altera intermediárias. O pipeline comum cria campos ausentes, normaliza tempo e duração, extrai números, classifica autenticação, preenche a chave e calcula a data de referência por arquivo.
3. [`_select_transformed_columns`](../src/teleutils/core/transformers/base_transformer.py#L671) seleciona, converte e renomeia as 39 entradas de `TARGET_SCHEMA`; [`_write_parquet`](../src/teleutils/core/transformers/base_transformer.py#L698) grava em `overwrite`, particionado por `no_tipo_chamada`.
4. No caminho materializado a extração usa a sessão do chamador e grava Parquet intermediário; no direto, o extrator usa `transformer.spark` e fornece o DataFrame diretamente. A sessão do transformador normalmente é derivada; o ramo de exceção está detalhado na seção 3.

## 2. Cobertura das colunas finais

| Coluna final | Status | Resultado da auditoria |
| :-- | :-- | :-- |
| `co_referencia` | Confirmada | Referência do layout; no SS8BF deriva de recorte de `_referencia`; recebe tratamento de chave. |
| `co_referencia_sip` | Confirmada | Huawei e Vivo VoLTE ou PCL; ausente nos demais, com sentinela de chave. |
| `dh_referencia` | Confirmada | Nokia, Italtel e SS8BF; parsing e limite mínimo, inclusive para nulo. |
| `dh_chamada` | Confirmada | Composição, escolha ou recorte específico do layout, seguido de parsing e limite mínimo. |
| `dh_fim_chamada` | Confirmada | As dez tabelas que podem usar o ramo alternativo agora remetem às fontes de início e duração; Sigma não cai nesse ramo. |
| `qt_duracao_segundos` | Confirmada | `try_cast` comum com padrão zero; Ericsson GSM pode falhar antes, no cast dos componentes da duração. |
| `co_numero_origem` | Parcialmente correta | A origem e o retorno da UDF estão corretos; falta a prioridade das tentativas e o limite de uma ocorrência por padrão. |
| `ic_numero_origem_valido` | Parcialmente correta | A mesma seleção de candidatos determina o booleano; a descrição não permite reproduzir a decisão quando há múltiplas ocorrências. |
| `co_numero_origem_original` | Confirmada | A tabela distingue o valor anterior à chave, o nulo preenchido e a string vazia preservada. |
| `co_numero_destino` | Parcialmente correta | A escolha Nokia por `FORW` está correta; o destino compartilha a seleção de candidatos incompleta na documentação da UDF. |
| `ic_numero_destino_valido` | Parcialmente correta | A origem do indicador está correta, mas a regra que seleciona o candidato de destino precisa do mesmo detalhamento. |
| `co_numero_destino_original` | Confirmada | A tabela distingue a restauração, a escolha Nokia e o preenchimento posterior da chave. |
| `de_resultado_chamada` | Confirmada | Cópias, classificações e fallbacks variam conforme o layout; chave recebe sentinela em nulo. |
| `co_resposta_sip` | Confirmada | Huawei atende ao discriminador `recordType`; a projeção distingue inteiro, string e nulo sem tipo. |
| `no_autenticacao` | Confirmada | Derivada do `verstat` Huawei/Vivo; demais layouts não fornecem `_autenticacao`. |
| `no_prestadora_cdr` | Confirmada | Argumento ou segmento `-4`, inclusive de coluna interna de caminho presente no Parquet. |
| `co_rota_entrada` | Confirmada | Campo por layout, seguido de preenchimento da chave. |
| `co_rota_saida` | Confirmada | Campo por layout, seguido de preenchimento da chave. |
| `co_bilhetador` | Confirmada | Campo por layout, seguido de preenchimento da chave. |
| `co_cgi_origem` | Confirmada | Composição GSM ou decodificação VoLTE; Nokia depende de prestadora e Huawei do papel do nó. |
| `co_cgi_origem_hex` | Confirmada | Rede Huawei com condição de papel ou campo hexadecimal Vivo. |
| `no_tecnologia_celula_origem` | Confirmada | Primeiro trecho de informação de rede nos dois fluxos VoLTE. |
| `co_imei_origem` | Confirmada | Composição Ericsson GSM, cópia Nokia, filtro Huawei ou limpeza Vivo. |
| `co_imsi_origem` | Confirmada | Composição Ericsson GSM, cópia Nokia/Vivo ou primeiro objeto JSON Huawei. |
| `ed_ip_origem` | Confirmada | Sem fonte nos catálogos padrão; criado nulo. |
| `nu_porta_ip_origem` | Confirmada | Sem fonte nos catálogos padrão; criado nulo e convertido para inteiro. |
| `co_cgi_destino` | Confirmada | Composição GSM ou decodificação VoLTE para o lado de destino. |
| `co_cgi_destino_hex` | Confirmada | Rede Huawei com condição de papel ou campo hexadecimal Vivo. |
| `no_tecnologia_celula_destino` | Confirmada | Primeiro trecho da informação de rede nos dois fluxos VoLTE. |
| `co_imei_destino` | Confirmada | Composição, cópia, filtro ou limpeza conforme o layout. |
| `co_imsi_destino` | Confirmada | Composição, cópia ou parsing JSON condicionado ao papel. |
| `ed_ip_destino` | Confirmada | Sem fonte nos catálogos padrão; criado nulo. |
| `nu_porta_ip_destino` | Confirmada | Sem fonte nos catálogos padrão; criado nulo e convertido para inteiro. |
| `de_agente_usuario` | Confirmada | Origem Huawei VoLTE TIM; nulo nos demais catálogos padrão. |
| `co_esquema_extracao` | Confirmada | Literal `cdr_schema` fornecido ao extrator. |
| `no_tipo_cdr` | Confirmada | `_tipo_cdr` prevalece inclusive nulo; sem ele, argumento ou segmento `-2` da fonte de caminho efetiva. |
| `no_arquivo_origem` | Confirmada | Coluna mapeada prevalece quando não nula; os caminhos de inferência e a ausência de validação do nome estão descritos. |
| `dt_referencia_arquivo_origem` | Confirmada | Usa `arquivo_origem` efetivo e a data de início normalizada; maior frequência, empate pela data mais recente e junção à esquerda. |
| `no_tipo_chamada` | Confirmada | A síntese distingue rótulo, fallback nulo e sentinela no AXE, além do cast explícito no PCL. |

## 3. Divergências encontradas

### `co_numero_origem`, `co_numero_destino`, `ic_numero_origem_valido` e `ic_numero_destino_valido`

**Classificação:** parcialmente corretas.

**O que a documentação afirma:** o [detalhamento de números](teleutils_linhagem_transformacoes_dados.md#L1583) identifica limpeza, tentativa por comprimento, fallback e rejeição de números repetidos. A [tabela de auxiliares](teleutils_linhagem_transformacoes_dados.md#L2603) enumera as famílias de padrões, mas não deixa claro qual candidato vence nem o que acontece quando o primeiro candidato de um padrão é rejeitado.

**O que foi identificado no código:** [`extract_number`](../src/teleutils/preprocessing/phone_number_extractor.py#L307) tenta o padrão do comprimento primeiro. Em falha, [`_search_number`](../src/teleutils/preprocessing/phone_number_extractor.py#L281) percorre [`FALLBACK_PATTERNS`](../src/teleutils/preprocessing/phone_number_extractor.py#L225) nesta ordem: móvel fim/início, fixo fim/início, CNG fim/início, a cobrar `9090`, depois móvel/fixo/CNG em qualquer posição. [`_extract_number`](../src/teleutils/preprocessing/phone_number_extractor.py#L262) usa uma única chamada a `search`, pega o último grupo capturado e abandona esse padrão se o candidato for rejeitado; não procura a ocorrência seguinte do mesmo padrão. [`REJECTED_NUMBERS_PATTERN`](../src/teleutils/preprocessing/phone_number_extractor.py#L243) inclui sequências homogêneas e dois blocos consecutivos de dígitos distintos, com CN opcional.

**Linhagem identificada:**

```text
Campo de origem/destino → extração e regra do layout → numero_origem ou numero_destino
→ pandas UDF → limpeza → tentativa por comprimento → primeiro fallback aceito
→ struct (numero_extraido, extracao_sucesso)
→ número: preenchimento de chave + cast e alias; indicador: cast e alias
```

**Problema identificado:** a ordem e o limite de busca afetam qual número sai e se a extração é bem-sucedida para entradas com mais de um candidato. Em Python puro, com um padrão sintético de oito dígitos, `11112222/12345678` não produziu captura aceita, apesar de `12345678` não ser rejeitado: a primeira ocorrência encerrou a tentativa daquele padrão. Isso demonstra o auxiliar, não o resultado do conjunto de fallbacks para essa entrada em Spark.

**Correção recomendada:** explicitar a prioridade dos padrões, a primeira ocorrência por padrão, o último grupo capturado e a regra de rejeição. Referenciar a mesma regra para os dois números e os dois indicadores, sem duplicar o catálogo de regex.

### `show_traceback` (diagnóstico, sem efeito na linhagem)

**Classificação:** imprecisão transversal, sem coluna afetada.

**O que a documentação afirma:** a [visão geral](teleutils_linhagem_transformacoes_dados.md#L48) agrupa o detalhamento de mensagens e tracebacks nos logs e no relatório.

**O que foi identificado no código:** a [execução do item](../src/teleutils/core/orchestrators/etl.py#L503) pode incluir o traceback Python no log. [`print_etl_report`](../src/teleutils/core/orchestrators/etl.py#L161) escolhe apenas entre a primeira linha e a mensagem de erro completa, sem recuperar nem imprimir separadamente um traceback Python.

**Caminho identificado:** exceção → log com traceback opcional; em separado, mensagem armazenada no resultado → primeira linha ou texto completo na impressão.

**Problema identificado e correção recomendada:** distinguir o conteúdo do log do conteúdo impresso. Manter a indicação correta de que a opção não altera colunas ou valores.

## 4. Transformações omitidas ou incompletas

- **Parsing e seleção de candidatos:** faltam a ordem de precedência dos fallbacks e o critério de avançar de padrão sem testar a segunda ocorrência no padrão atual.
- **Tratamento de rejeição:** a descrição genérica de dígitos repetidos não distingue os dois blocos consecutivos abrangidos pelo regex.
- **Casts, metadados, agregação e concatenação:** não foi identificada operação comum inteiramente ausente nos caminhos examinados. Os achados anteriores sobre SIP, término derivado e validação da inferência foram resolvidos.

## 5. Funções auxiliares

| Função | Localização | Status da documentação | Problema |
| :-- | :-- | :-- | :-- |
| `add_source_metadata` | [`_extractors_utils.py`](../src/teleutils/core/extractors/_extractors_utils.py#L97) | Confirmada | Precedência dos metadados e escopo da validação delimitados. |
| `CDRParquetExtractor.extract_dataframe` | [`parquet_extractors.py`](../src/teleutils/core/extractors/parquet_extractors.py#L274) | Confirmada | Inclui coluna interna preexistente, projeção, nulos, `fill_char` e `unique`. |
| `CDRTextExtractor.extract_dataframe` | [`text_extractors.py`](../src/teleutils/core/extractors/text_extractors.py#L257) | Confirmada | CSV/texto, posições, metadados e filtros documentados. |
| `_null_if_blank`, `_concat_or_null`, `_build_composite_column` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L104) | Confirmadas | Diferença entre componentes nomeados e expressões, e truncamento de `lpad`, documentados. |
| `_concat_date_time` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L208) | Confirmada | Composição tudo-ou-nulo e condição de existência das colunas documentadas. |
| `_extract_cell_info`, `_format_cell_id` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L253) | Confirmadas | Regex, comprimentos, `concat_ws`, formato Huawei e ausência como `''` registrados. |
| `_extract_numbers`, `extract_number`, `_search_number`, `_extract_number`, `_is_rejected_number` | [`UDF`](../src/teleutils/core/transformers/base_transformer.py#L84), [`extração`](../src/teleutils/preprocessing/phone_number_extractor.py#L307), [`busca`](../src/teleutils/preprocessing/phone_number_extractor.py#L281) | Parcialmente corretas | A estrutura de retorno está correta; faltam ordem, limite de ocorrências e detalhe do regex de rejeição. A conversão Arrow/pandas não foi testada. |
| `_fill_missing_columns` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L538) | Confirmada | Cria `lit(None)`, não o sentinela mencionado no log. |
| `_cast_as_int` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L275) | Confirmada | `try_cast` com padrão tipado; o documento registra os usos reais, apesar da docstring desatualizada. |
| `_format_date_time` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L306) | Confirmada | Fórmula geral, ANSI e fontes alternativas de início e duração estão descritos. |
| `_extract_phone_numbers` e `_add_tn_validation_status` | [`números`](../src/teleutils/core/transformers/base_transformer.py#L431), [`autenticação`](../src/teleutils/core/transformers/base_transformer.py#L499) | Confirmadas | Restauração após a UDF e classificação por prefixo de `verstat` estão descritas. |
| `_fill_primary_key_columns` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L574) | Confirmada | `coalesce` por tipo e distinção entre nulo e string vazia constam no documento. |
| `_add_source_file_reference_date` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L379) | Confirmada | Agrupamento, desempate, descarte da coluna anterior, junção e posição no pipeline estão descritos. |
| `__init__`, `_validate_timestamp_type` e `_resolve_input` | [`construtor`](../src/teleutils/core/transformers/base_transformer.py#L163), [`validação`](../src/teleutils/core/transformers/base_transformer.py#L209), [`entrada`](../src/teleutils/core/transformers/base_transformer.py#L238) | Confirmadas | Identidade de sessão no modo direto e exceções à criação e à validação descritas. |
| `CDRTransformer.transform` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L490) | Documentada, não usada pelo orquestrador | Busca em `globals()`; o orquestrador usa `getattr` nos métodos da instância. |
| `_prepare_config`, `_create_components`, `_execute_item` | [`configuração`](../src/teleutils/core/orchestrators/config.py#L457), [`componentes`](../src/teleutils/core/orchestrators/etl.py#L285), [`execução`](../src/teleutils/core/orchestrators/etl.py#L503) | Caminhos principais confirmados | `schema`, seleção dos arquivos e metadados influenciam a entrada; a opção de materialização decide a fronteira física, não o contrato final. |
| `print_etl_report` | [`etl.py`](../src/teleutils/core/orchestrators/etl.py#L161) | Imprópria quanto ao diagnóstico | A função mostra a mensagem completa ou a primeira linha, não o traceback Python. Não altera linhagem. |

## 6. Auditoria da etapa final

Cada operação abaixo é `cast` para o tipo indicado e `alias` para o nome final. A tabela verifica a projeção, incluindo as afirmações sobre o tipo de entrada quando o documento as faz.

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
| `codigo_resposta_sip` | cast string + alias, a partir de inteiro, string ou nulo sem tipo | `co_resposta_sip` | Sim |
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
| `tipo_chamada` | cast string + alias | `no_tipo_chamada` | Sim |

A seleção exclui as demais colunas, incluindo `servico` e intermediárias não presentes no contrato. A gravação usa `overwrite` e `partitionBy("no_tipo_chamada")`. As 39 colunas são o contrato lógico; a coluna de partição é representada na estrutura de diretórios da saída. A [etapa final documentada](teleutils_linhagem_transformacoes_dados.md#L2437) distingue corretamente a validação condicional de sessão e os casts explícitos, sempre presentes na projeção.

## 7. Múltiplos caminhos

### Caminhos de layout examinados

| Layout | Reconstrução principal a partir do código |
| :-- | :-- |
| `smp_ericsson_gsm` | Duração por três recortes; início/término por data e hora; células, IMSIs e IMEIs por componentes; `status_chamada` não alimenta resultado. |
| `smp_nokia_gsm` | Primeira duração não nula após `FFFFFF`; início por `coalesce`; término UCA e destino FORW dependem de `record_type`; MNC por prestadora. |
| `smp_huawei_volte_tim` | ATS inverte pares; IBCF usa regex SIP; restauração, autenticação, células e IMEI/IMSI dependem de tipo e papel. |
| `smp_ericsson_volte_vivo` | Primeiro trecho do número alimenta UDF e o texto completo é restaurado; tecnologia e células derivam das informações de rede. |
| `stfc_italtel_ngn_tim` | Data e hora compostas; referência temporal usa máscara própria; término nulo é derivado. |
| `stfc_sigma_claro` | `-+$` removido de todas as mapeadas; `concat_ws` compõe tempos; tipo de chamada ausente. |
| `stfc_huawei_ngn` | CSV, início/término compostos e tabelas de tipo e resultado. |
| `stfc_huawei_ngn_tim` | Datas extraídas diretamente; sem tipo e resultado no catálogo padrão. |
| `stfc_fcdr_vivo` | CSV; `_tipo_cdr` prevalece; data composta e resultado inteiro absoluto classificado. |
| `stfc_7n_oi` | Texto fixo com filtro `<`, remoção de preenchimento e classificação de resultado. |
| `stfc_tropico_oi` | Texto fixo com filtro `#` e remoção de hífens finais; `try_cast` com padrão nulo para tipo e zero para resultado, que também recebe `abs`. |
| `stfc_axe_claro` | CSV com `value string`; recorta, retira hífens finais e faz `trim`; data inicial compõe o término; resultado usa `try_cast` com padrão zero, sem `abs`. |
| `stfc_pcl_claro` | CSV com `value string` e recortes fixos; referências em posições distintas, resultado condicionado a `3`. |
| `stfc_tropico_lega_claro` | CSV: rotas nos índices 17/18 e referência no 42; tipo constante `tandem`. |
| `stfc_tropico_legb_claro` | Mesmo método LEGA, mas rotas nos índices 14/15 e referência no 45. |
| `stfc_pit_claro` | CSV com schema, filtro de registro `5`; recortes temporais e tipo por `originatingoperator`. |
| `stfc_ss8bf_claro` | CSV com schema, início não nulo; referência recortada e tipo por identificadores e encaminhamento. |

**Caminhos ausentes ou incorretos na documentação:** não foi identificado um layout ou modo de execução inteiramente ausente. Os ramos de término nulo, resposta SIP sem fonte, caminho interno e falhas na configuração de sessão foram corrigidos na versão atual. O caminho de escolha entre candidatos na UDF continua incompleto (seção 3).

**Modos de execução:** no materializado, `extract` grava o intermediário na sessão do chamador e `_resolve_input` o lê na sessão do transformador. No direto, `extract_dataframe` usa `transformer.spark` e `_resolve_input` exige essa mesma sessão. A validação de `TIMESTAMP_NTZ` depende do resultado da configuração no construtor. A documentação não presume igualdade de configurações SQL ou de resultados; isso está correto.

## 8. Ambiguidades e limites

| Elemento afetado | Interrupção, evidência e recomendação |
| :-- | :-- |
| Campos posicionais sem schema nomeado | Os catálogos fornecem índice ou posição/largura, não nome do produtor. Manter a posição como limite da linhagem e não inventar nomes. |
| AXE e PCL | O extrator lê `value string` por CSV antes de `substring`; o conteúdo real com vírgulas, aspas ou espaços depende dos arquivos. Manter a advertência e validar com amostras reais. |
| Tipos físicos Parquet e comparações Nokia/Vivo | O extrator não impõe tipos às fontes presentes. A coerção e os valores dependem dos schemas reais e de ANSI; registrar tipos e configuração observados antes de afirmar resultados. |
| ANSI e casts / `getItem(0)` Huawei | O código não fixa `spark.sql.ansi.enabled`. A incerteza persiste nos casts simples (componentes da duração Ericsson GSM, código FCDR e resultado Huawei) e no acesso ao primeiro IMSI. Não estender essa ressalva às conversões numéricas inválidas tratadas por `_cast_as_int`. |
| Entradas da pandas UDF | A função Python retorna a entrada original em falha, mas a representação de nulos e valores não string ao cruzar Arrow/pandas não foi verificada nesta auditoria. Não generalizar resultados de execução sem teste. |
| JSON e URIs Huawei | O código consulta o primeiro elemento, mas a estrutura efetiva, a ordem e os prefixos reais dependem dos dados. Descrever a operação sem inferir a semântica dos valores. |
| Data por arquivo | A chave de agregação é `arquivo_origem`, não o caminho completo. Não se sabe se nomes homônimos ocorrem no mesmo lote; registrar o risco sem afirmar sua ocorrência. |
| Campo interno de caminho em Parquet | A precedência, quando o campo existe, é determinada pelo código. A investigação para no schema físico de entrada: não há evidência de que os Parquets reais contenham esse campo ou de que ele seja inválido. |
| Modos materializado e direto | As sessões e a fronteira de persistência diferem; nenhuma comparação integral foi realizada aqui. Documentar os dois caminhos sem afirmar equivalência irrestrita. |

## 9. Problemas metodológicos

- **Associação por nome:** não foi detectada como fundamento dos caminhos examinados; o documento distingue `status_chamada` de `resultado_chamada` e o original Nokia sem sublinhado da coluna de restauração.
- **Funções indiretas:** as chamadas principais estão identificadas, mas a síntese da UDF termina antes de explicar a precedência e a rejeição de candidatos.
- **Origens e intermediárias:** o detalhamento por layout identifica `record_type` nos ramos Nokia e remete às fontes alternativas de término. O discriminador Huawei agora aparece também na síntese SIP.
- **Múltiplas origens e condições:** caminho preexistente no Parquet, fallback de sessão e tratamento final do AXE estão contemplados.
- **Transformação versus renomeação:** a projeção final separa cast e alias, e a síntese de tipo distingue cast PCL de cópia.
- **Cobertura:** 39 colunas estão presentes em cada uma das 17 tabelas. A presença estrutural não garante completude de origem nem correção semântica.

## 10. Itens confirmados

- O contrato possui 39 colunas, sendo 15 de chave preenchidas conforme seus tipos, e a seleção final usa a ordem de `TARGET_SCHEMA`.
- Huawei ATS inverte pares sem cortar prefixo; IBCF extrai dígitos SIP; o tratamento de autenticação dos outros tipos é nulo.
- Nokia usa `forwarding_number`, não `forwarded_to_number`, para o destino quando `FORW`.
- Números originais nulos recebem `__NULL__` na chave; strings vazias não são nulas. A documentação agora distingue o valor anterior ao preenchimento do resultado final.
- As seis linhas sem campo direto de término identificam as fontes de início e duração; a regra comum também cobre término direto nulo.
- As dez linhas cujo término direto pode ficar nulo agora remetem às fontes da duração e do início; o Sigma permanece fora desse ramo.
- A resposta SIP diferencia a origem inteira Huawei VoLTE, as três origens CSV e a criação nula nos 13 fluxos restantes.
- A descrição de duração Ericsson GSM agora condiciona o fallback para zero ao comportamento do cast e ressalva o erro possível com ANSI ativo.
- Trópico Oi e AXE usam `try_cast` por meio de `_cast_as_int` nos códigos documentados. O preenchimento do AXE é removido antes de `trim`, e o rótulo CO3 do código 29 coincide com a tabela.
- Vivo VoLTE usa `try_element_at` e restaura o número de origem completo após a UDF.
- A data de referência usa frequência por nome de arquivo e desempata pela data mais recente. A última etapa comum descarta e recalcula a coluna anterior por agregação e `left join`.
- Metadados distinguem o campo interno preexistente no Parquet da origem usada pelo leitor de texto. A validação não inclui `arquivo_origem`.
- LEGA e LEGB compartilham o método de transformação, mas seus índices de rotas e referência diferem.
- Sigma remove hífens finais no extrator e usa `concat_ws` nas datas; os campos IP e porta não são alimentados pelos catálogos padrão.
- As duas rotas de execução e suas diferenças de sessão estão descritas sem pressupor equivalência.

## Checklist final

### Cobertura

- [x] Todas as colunas finais foram identificadas.
- [x] Todas foram comparadas com a documentação, com os limites semânticos descritos no resumo.
- [x] Todas as funções principais relevantes foram verificadas.
- [ ] Todas as funções auxiliares relevantes foram verificadas exaustivamente em execução.
- [x] A etapa final foi auditada.

### Linhagem

- [ ] Todas as origens de todas as 663 linhas foram verificadas semanticamente de ponta a ponta.
- [x] As colunas extraídas foram confrontadas com os catálogos para as fontes e posições mencionadas.
- [ ] Todas as colunas intermediárias e todas as transformações foram verificadas para cada combinação de dados.
- [x] As renomeações e casts da etapa final foram verificados.
- [ ] Todos os caminhos condicionais foram verificados em execução; apenas o caso isolado da seleção da primeira ocorrência foi executado em Python puro.

### Documentação

- [x] Não há colunas finais sem classificação.
- [x] Os achados deste relatório não dependem de associação apenas por nomes.
- [x] As ambiguidades e os múltiplos caminhos principais foram registrados.
- [x] As funções auxiliares comuns relevantes foram verificadas estaticamente.
- [ ] A comparação integral entre os modos e a validação com CDRs reais foram concluídas.
