# Relatório de Auditoria da Documentação de Linhagem de Dados

## 1. Resumo executivo

**Resultado: Aprovada com ressalvas.** A [documentação auditada](teleutils_linhagem_transformacoes_dados.md) apresenta as 39 colunas finais nos 17 layouts e corrigiu os achados anteriores. Resta uma lacuna localizada nas tabelas de origem do término derivado quando o campo direto existe, mas é nulo.

| Classificação por coluna final | Quantidade |
| :-- | --: |
| Total | 39 |
| Confirmadas | 38 |
| Parcialmente corretas | 1 |
| Incorretas | 0 |
| Não documentadas | 0 |
| Ambíguas como classificação documental | 0 |

O status corresponde ao achado mais grave para a coluna, não a todos os seus caminhos. **Confirmada** significa que não foi encontrada divergência nos aspectos examinados, não uma certificação exaustiva de cada valor possível. A regra geral de término derivado está correta; a ressalva diz respeito à explicitação das suas fontes em algumas tabelas por layout.

### Escopo e método

A auditoria partiu do código, excluindo `robocalls`, e só depois comparou a documentação: contrato e escrita em [`_config.py`](../src/teleutils/_config.py#L118) e [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L544); 17 layouts nos catálogos de [Parquet](../src/teleutils/core/extractors/schemas/parquet.py#L113) e [texto](../src/teleutils/core/extractors/schemas/text.py#L194); [extratores](../src/teleutils/core/extractors/), [metadados](../src/teleutils/core/extractors/_extractors_utils.py#L188), [transformadores](../src/teleutils/core/transformers/transformers.py#L434), [extração telefônica](../src/teleutils/preprocessing/phone_number_extractor.py#L307) e [orquestração](../src/teleutils/core/orchestrators/etl.py#L264).

Foram inspecionadas as expressões executáveis dos métodos, os auxiliares e o contrato. Uma comparação automatizada confrontou as fontes nominais e posições mencionadas nas tabelas com os catálogos, e verificou a presença das colunas. Essa verificação estrutural **não prova a correção semântica integral das 663 linhas**: a leitura semântica foi concentrada nos caminhos, dependências e limites destacados neste relatório. Não foram executados novos testes Spark nem usados CDRs reais nesta auditoria; os testes mencionados no documento auditado não foram reproduzidos aqui.

### Reconstrução independente do pipeline

1. O catálogo define a projeção de campos de origem para nomes extraídos. Parquet cria campos mapeados ausentes como nulo string; texto seleciona índices ou recorta `value`. Os metadados são adicionados antes dos filtros de texto.
2. O transformador do layout constrói e altera intermediárias. O pipeline comum cria campos ausentes, normaliza tempo e duração, extrai números, classifica autenticação, preenche a chave e calcula a data de referência por arquivo.
3. [`_select_transformed_columns`](../src/teleutils/core/transformers/base_transformer.py#L588) seleciona, converte e renomeia as 39 entradas de `TARGET_SCHEMA`; [`_write_parquet`](../src/teleutils/core/transformers/base_transformer.py#L615) grava em `overwrite`, particionado por `no_tipo_chamada`.
4. No caminho materializado a extração usa a sessão do chamador e grava Parquet intermediário; no direto, o extrator usa a sessão isolada do transformador e fornece o DataFrame diretamente. Não se presume equivalência de configuração ou resultado.

## 2. Cobertura das colunas finais

| Coluna final | Status | Resultado da auditoria |
| :-- | :-- | :-- |
| `co_referencia` | Confirmada | Referência do layout; no SS8BF deriva de recorte de `_referencia`; recebe tratamento de chave. |
| `co_referencia_sip` | Confirmada | Huawei e Vivo VoLTE ou PCL; ausente nos demais, com sentinela de chave. |
| `dh_referencia` | Confirmada | Nokia, Italtel e SS8BF; parsing e limite mínimo, inclusive para nulo. |
| `dh_chamada` | Confirmada | Composição, escolha ou recorte específico do layout, seguido de parsing e limite mínimo. |
| `dh_fim_chamada` | Parcialmente correta | Regra geral e seis fluxos sem término direto estão corretos; algumas tabelas com término direto não enumeram as fontes alternativas de início e duração. |
| `qt_duracao_segundos` | Confirmada | Ericsson GSM descreve a conversão e ressalva que o cast inválido pode falhar com ANSI ativo. |
| `co_numero_origem` | Confirmada | Pré-processamento por layout e campo de número retornado pela UDF. |
| `ic_numero_origem_valido` | Confirmada | Indicador da mesma extração de origem. |
| `co_numero_origem_original` | Confirmada | A tabela distingue o valor anterior à chave, o nulo preenchido e a string vazia preservada. |
| `co_numero_destino` | Confirmada | A tabela Nokia identifica `record_type` como controlador de `FORW`. |
| `ic_numero_destino_valido` | Confirmada | A tabela Nokia identifica a mesma escolha condicional que alimenta a UDF. |
| `co_numero_destino_original` | Confirmada | A tabela distingue a restauração, a escolha Nokia e o preenchimento posterior da chave. |
| `de_resultado_chamada` | Confirmada | Cópias, classificações e fallbacks variam conforme o layout; chave recebe sentinela em nulo. |
| `co_resposta_sip` | Confirmada | Copiada em alguns layouts; Huawei deriva do código convertido e aplica cast final para string. |
| `no_autenticacao` | Confirmada | Derivada do `verstat` Huawei/Vivo; demais layouts não fornecem `_autenticacao`. |
| `no_prestadora_cdr` | Confirmada | Argumento explícito ou segmento inferido do caminho. |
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
| `no_tipo_cdr` | Confirmada | `_tipo_cdr`, inclusive nula, prevalece quando existe; senão argumento ou caminho. |
| `no_arquivo_origem` | Confirmada | Campo mapeado com fallback para nome do caminho ou nome inferido diretamente. |
| `dt_referencia_arquivo_origem` | Confirmada | Agregação por nome de arquivo e data normalizada, com desempate pela data mais recente. |
| `no_tipo_chamada` | Confirmada | Cópia, classificação, derivação, constante ou sentinela conforme o fluxo; chave de partição. |

## 3. Divergências encontradas

### `dh_fim_chamada`

**Classificação:** parcialmente correta.

**O que a documentação afirma:** a [tabela Nokia](teleutils_linhagem_transformacoes_dados.md#L298) registra os campos de término e `record_type` e remete à regra comum `[FIM]`. A [regra comum](teleutils_linhagem_transformacoes_dados.md#L92) e o [detalhamento transversal](teleutils_linhagem_transformacoes_dados.md#L1521) explicam corretamente que um término nulo é calculado a partir do início e da duração.

**O que foi identificado no código:** `record_type → tipo_chamada` controla `UCA` no Nokia. Se o término escolhido for nulo, [`_format_date_time`](../src/teleutils/core/transformers/base_transformer.py#L230) usa o início e a duração normalizados, inclusive nos layouts que possuem campos diretos de término.

**Linhagem identificada:**

```text
Nokia: record_type → tipo_chamada
release_time / charging_end_time → data_hora_desconexao / data_hora_fim
→ escolha UCA → data_hora_fim nula
in_channel_allocated_time / call_reference_time
→ data_hora_alocacao_canal / data_hora_referencia → data_hora
campos *_duration → _duracao_* → coalesce → duracao
→ normalização → data_hora + make_interval(secs=duracao)
→ data_hora_fim → cast e alias → dh_fim_chamada
```

**Problema identificado:** nas tabelas de layouts com término direto, como Nokia, Ericsson GSM e PIT, as células de origem dessa coluna não enumeram as fontes alternativas de início e duração. O ramo não está ausente do documento: ele é descrito na legenda e no detalhamento transversal, e as fontes podem ser recuperadas nas linhas de início e duração.

**Correção recomendada:** nas tabelas afetadas, indicar que o ramo nulo também depende das fontes de `dh_chamada` e `qt_duracao_segundos`, ou referenciar explicitamente essas linhas. Preservar a diferença entre término nulo e término não nulo inválido.

### Achados anteriores corrigidos

- As tabelas transversais dos números originais agora distinguem os valores antes da chave dos valores finais, incluindo `NULL → __NULL__` e a preservação de `''`.
- As linhas Nokia de destino e término agora identificam `record_type`; as seis tabelas sem campo direto de término registram as fontes de início e duração.
- A descrição específica de duração Ericsson GSM agora ressalva a possibilidade de erro de cast com ANSI ativo.

## 4. Transformações omitidas ou incompletas

- **Condicionais e múltiplas origens:** a regra de fallback do término está descrita, mas algumas células de origem por layout não apontam os campos de início e duração usados quando o término direto é nulo.
- **Preenchimento de chave e conversões:** os achados anteriores sobre números originais e ANSI foram corrigidos; os casts e os sentinelas comuns constam na legenda e na projeção final.
- **Agregação, parsing, concatenação e auxiliares:** as operações comuns examinadas constam no documento. Não foi identificada uma transformação comum totalmente ausente; isto não constitui revisão semântica exaustiva das 663 linhas.

## 5. Funções auxiliares

| Função | Localização | Status da documentação | Problema |
| :-- | :-- | :-- | :-- |
| `add_source_metadata` | [`_extractors_utils.py`](../src/teleutils/core/extractors/_extractors_utils.py#L188) | Confirmada | Precedência de `_tipo_cdr`, argumentos, caminho e `arquivo_origem` descrita. |
| `CDRParquetExtractor.extract_dataframe` | [`parquet_extractors.py`](../src/teleutils/core/extractors/parquet_extractors.py#L266) | Confirmada | Projeção, nulos, `fill_char` e `unique` documentados. |
| `CDRTextExtractor.extract_dataframe` | [`text_extractors.py`](../src/teleutils/core/extractors/text_extractors.py#L252) | Confirmada | CSV/texto, posições, metadados e filtros documentados. |
| `_null_if_blank`, `_concat_or_null`, `_build_composite_column` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L104) | Confirmadas | Diferença entre componentes nomeados e expressões, e truncamento de `lpad`, documentados. |
| `_concat_date_time` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L208) | Confirmada | Composição tudo-ou-nulo e condição de existência das colunas documentadas. |
| `_extract_cell_info`, `_format_cell_id` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L253) | Confirmadas | Regex, comprimentos, `concat_ws`, formato Huawei e ausência como `''` registrados. |
| `_extract_numbers`, `extract_number` e auxiliares | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L75); [`phone_number_extractor.py`](../src/teleutils/preprocessing/phone_number_extractor.py#L307) | Confirmadas com ressalva de execução | UDF, padrões e fallback descritos; valores Arrow/pandas não foram verificados nesta auditoria. |
| `_fill_missing_columns` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L461) | Confirmada | Cria `lit(None)`, não o sentinela mencionado no log. |
| `_format_date_time` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L230) | Confirmada com ressalva de rastreabilidade | Fórmula geral e ANSI descritos; ver fontes alternativas do término na seção 3. |
| `_extract_phone_numbers` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L354) | Confirmada | Restauração após a UDF está descrita. |
| `_fill_primary_key_columns` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L497) | Confirmada | `coalesce` por tipo e distinção entre nulo e string vazia constam no documento. |
| `_add_source_file_reference_date` | [`base_transformer.py`](../src/teleutils/core/transformers/base_transformer.py#L311) | Confirmada | Agrupamento, desempate, junção e chamada no pipeline descritos; docstring do código está desatualizada quanto ao uso. |
| `CDRTransformer.transform` | [`transformers.py`](../src/teleutils/core/transformers/transformers.py#L486) | Documentada, não usada pelo orquestrador | Busca em `globals()`; o orquestrador usa `getattr` nos métodos da instância. |

## 6. Auditoria da etapa final

Cada operação abaixo é `cast` para o tipo indicado e `alias` para o nome final. O cast é conversão de tipo, não mera renomeação. A tabela verifica a projeção; as divergências anteriores concernem a etapas precedentes.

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
| `tipo_chamada` | cast string + alias | `no_tipo_chamada` | Sim |

A seleção exclui as demais colunas, incluindo `servico` e intermediárias não presentes no contrato. A gravação usa `overwrite` e `partitionBy("no_tipo_chamada")`. As 39 colunas são o contrato lógico; a coluna de partição é representada na estrutura de diretórios da saída.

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
| `stfc_tropico_oi` | Texto fixo com filtro `#`; tipo e resultado por comparação e classificação. |
| `stfc_axe_claro` | CSV com `value string` e recortes fixos; data inicial usada na composição do término. |
| `stfc_pcl_claro` | CSV com `value string` e recortes fixos; referências em posições distintas, resultado condicionado a `3`. |
| `stfc_tropico_claro_lega` | CSV: rotas nos índices 17/18 e referência no 42; tipo constante `tandem`. |
| `stfc_tropico_claro_legb` | Mesmo método LEGA, mas rotas nos índices 14/15 e referência no 45. |
| `stfc_pit_claro` | CSV com schema, filtro de registro `5`; recortes temporais e tipo por `originatingoperator`. |
| `stfc_ss8bf_claro` | CSV com schema, início não nulo; referência recortada e tipo por identificadores e encaminhamento. |

**Caminhos ausentes ou incorretos na documentação:** não foi identificado um layout ou modo de execução inteiramente ausente. A dependência das fontes de início e duração é explicitada na regra comum, mas não em todas as linhas de término direto; ver seção 3.

**Modos de execução:** no materializado, `extract` grava o intermediário da sessão do chamador e `_resolve_input` o lê na sessão do transformador. No direto, `extract_dataframe` usa `transformer.spark` e `_resolve_input` exige essa mesma sessão. A configuração `TIMESTAMP_NTZ` é validada na transformação. A documentação não presume igualdade de SQL ou de resultados; isso está correto.

## 8. Ambiguidades e limites

| Elemento afetado | Interrupção, evidência e recomendação |
| :-- | :-- |
| Campos posicionais sem schema nomeado | Os catálogos fornecem índice ou posição/largura, não nome do produtor. Manter a posição como limite da linhagem e não inventar nomes. |
| AXE e PCL | O extrator lê `value string` por CSV antes de `substring`; o conteúdo real com vírgulas, aspas ou espaços depende dos arquivos. Manter a advertência e validar com amostras reais. |
| Tipos físicos Parquet e comparações Nokia/Vivo | O extrator não impõe tipos às fontes presentes. A coerção e os valores dependem dos schemas reais e de ANSI; registrar tipos e configuração observados antes de afirmar resultados. |
| ANSI e casts / `getItem(0)` Huawei | O código não fixa `spark.sql.ansi.enabled`; um cast inválido ou índice fora dos limites pode falhar dependendo da sessão. Registrar configuração efetiva e testar os casos relevantes. |
| Entradas da pandas UDF | A função Python retorna a entrada original em falha, mas a representação de nulos e valores não string ao cruzar Arrow/pandas não foi verificada nesta auditoria. Não generalizar resultados de execução sem teste. |
| JSON e URIs Huawei | O código consulta o primeiro elemento, mas a estrutura efetiva, a ordem e os prefixos reais dependem dos dados. Descrever a operação sem inferir a semântica dos valores. |
| Data por arquivo | A chave de agregação é `arquivo_origem`, não o caminho completo. Não se sabe se nomes homônimos ocorrem no mesmo lote; registrar o risco sem afirmar sua ocorrência. |
| Modos materializado e direto | As sessões e a fronteira de persistência diferem; nenhuma comparação integral foi realizada aqui. Documentar os dois caminhos sem afirmar equivalência irrestrita. |

## 9. Problemas metodológicos

- **Associação por nome:** não foi detectada como fundamento dos caminhos examinados; o documento distingue `status_chamada` de `resultado_chamada` e o original Nokia sem sublinhado da coluna de restauração.
- **Funções indiretas:** os principais auxiliares e a UDF são identificados; a existência de links e nomes não substitui verificação de todos os valores de execução.
- **Origens e intermediárias:** `record_type` foi acrescentado às linhas Nokia. Em algumas linhas de término direto falta remissão às fontes alternativas de início e duração, descritas nas demais seções.
- **Múltiplas origens e condições:** os ramos principais são explicitados; as tabelas dos números originais agora distinguem os resultados antes e depois do preenchimento da chave.
- **Transformação versus renomeação:** a projeção final é corretamente apresentada como cast mais alias.
- **Cobertura:** 39 colunas estão presentes em cada uma das 17 tabelas. A presença estrutural não garante completude de origem nem correção semântica.

## 10. Itens confirmados

- O contrato possui 39 colunas, sendo 15 de chave preenchidas conforme seus tipos, e a seleção final usa a ordem de `TARGET_SCHEMA`.
- Huawei ATS inverte pares sem cortar prefixo; IBCF extrai dígitos SIP; o tratamento de autenticação dos outros tipos é nulo.
- Nokia usa `forwarding_number`, não `forwarded_to_number`, para o destino quando `FORW`.
- Números originais nulos recebem `__NULL__` na chave; strings vazias não são nulas. A documentação agora distingue o valor anterior ao preenchimento do resultado final.
- As seis linhas sem campo direto de término identificam as fontes de início e duração; a regra comum também cobre término direto nulo.
- A descrição de duração Ericsson GSM agora condiciona o fallback para zero ao comportamento do cast e ressalva o erro possível com ANSI ativo.
- Vivo VoLTE usa `try_element_at` e restaura o número de origem completo após a UDF.
- A data de referência usa frequência por nome de arquivo e desempata pela data mais recente.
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
- [ ] Todos os caminhos condicionais foram verificados em execução.

### Documentação

- [x] Não há colunas finais sem classificação.
- [x] Os achados deste relatório não dependem de associação apenas por nomes.
- [x] As ambiguidades e os múltiplos caminhos principais foram registrados.
- [x] As funções auxiliares comuns relevantes foram verificadas estaticamente.
- [ ] A comparação integral entre os modos e a validação com CDRs reais foram concluídas.
