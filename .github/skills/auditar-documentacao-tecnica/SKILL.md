---
name: auditar-documentacao-tecnica
description: Audita a documentação técnica do teleutils contra o código atual, verificando a API pública, os exemplos, os guias, o README e a navegação. Registra evidências e recomendações em um relatório interno sem alterar os documentos auditados.
user-invocable: true
---

# Auditoria da documentação técnica do teleutils

Determine se um leitor consegue instalar o projeto, compreender sua arquitetura e usar as interfaces públicas seguindo a documentação atual. Identifique afirmações incorretas, omissões, exemplos inválidos, contradições e problemas de navegação. Não implemente as recomendações.

## 1. Escopo e limites

Crie ou atualize **exclusivamente** `docs/internal_auditar_documentacao_tecnica.md`, em português brasileiro. Não altere código, testes, configurações, skills, exemplos, README ou documentos auditados. Não renomeie nem reclassifique arquivos. Não inclua links para o relatório em outros documentos.

Esta auditoria é independente de `documentar-teleutils`. Use os critérios editoriais dessa skill, não seu fluxo de edição. Não exija confirmação prévia da linhagem nem peça classificação de documentos para iniciar a análise. A correção da documentação exige uma execução separada.

| Alvo | O que verificar |
| :-- | :-- |
| `docs/teleutils_api.md` | Cobertura, contratos, organização por camada, exemplos e referências. |
| `README.md` | Instalação, configuração, uso inicial, arquitetura, limitações e acesso à documentação técnica. |
| Demais guias `teleutils_*.md` | Procedimentos, requisitos, exemplos, scripts e consistência com a implementação e os demais documentos, respeitadas as exceções abaixo. |
| `docs/teleutils_modelo_de_dados.md` | Nomes, ordem e cobertura dos campos contra a seleção final, inclusive partições. Verifique descrições e campos reservados apenas quando houver evidência; um nulo em um layout não prova ausência de implementação. |
| `docs/teleutils_linhagem_transformacoes_dados.md` | Somente existência, referências e coerência geral com os fluxos apresentados. Encaminhe dúvidas de linhagem para `auditar-linhagem-dados`; não declare auditadas as transformações por coluna. |
| `internal_*.md` | Verifique os guias internos aplicáveis ao uso ou desenvolvimento do projeto. Exclua relatórios de auditoria, inclusive o próprio relatório, das fontes e dos alvos. |
| Documentos sem categoria | Inventarie por nome e registre a classificação pendente sem presumir finalidade. |

Ignore módulos depreciados, inclusive `robocalls`. Identifique documentos `deprecated_` pelo nome, sem abrir seu conteúdo. Procure referências indevidas a eles nos documentos em escopo. Não consulte o DeepWiki nem acesse seus URLs.

Se um documento esperado estiver ausente, registre a ausência e continue com os demais. Distinga ausência comprovada de falha de acesso. Não crie o documento faltante nem considere seu conteúdo verificado.

## 2. Reconstrução independente

Siga esta ordem: **código e configurações → inventário de interfaces e fluxos → comparação documental → verificação dos exemplos → relatório**.

1. Registre a revisão Git e as alterações locais relevantes. Analise o estado de trabalho, sem restaurar arquivos. Não use relatórios anteriores, o README ou a referência da API para definir a lista inicial de interfaces.
2. Examine os pacotes ativos, `__init__.py`, reexportações, `__all__`, assinaturas, implementações, configurações de instalação, scripts e testes. Identifique os caminhos de importação públicos. Não trate toda definição sem `_` como exportação nem todo auxiliar como API pública.
3. Para cada interface, levante parâmetros, valores padrão, argumentos somente nomeados, entradas, retornos, exceções, efeitos colaterais e pré-requisitos relevantes. Siga as chamadas indiretas que determinam o contrato. Diferencie criação de DataFrame, ações Spark e persistência.
4. Reconstrua os modos de execução, dependências reais, formatos, destinos e limites de cada componente. Use testes como evidência de cenários, não como substitutos da implementação. Registre divergências entre código, testes, tipagem e docstrings sem atribuí-las automaticamente à documentação.
5. Só então inventarie os documentos e exemplos. Compare nos dois sentidos: procure interfaces implementadas sem documentação e interfaces documentadas inexistentes, removidas ou apresentadas no módulo errado. Compare também os documentos entre si.

Use a implementação atual para afirmações sobre o presente. Preserve o contexto de resultados históricos, datas e ambientes. Falta de evidência não comprova erro. Se a intenção de negócio ou o resultado depender de dados indisponíveis, registre exatamente o que não pôde ser determinado.

## 3. Critérios de comparação

### Arquitetura e API pública

Confira a ordem de leitura da referência e das apresentações gerais no README. Ela **não** representa uma sequência obrigatória de chamadas. Use os pontos abaixo como roteiro de inspeção, não como inventário fechado. Confirme cada nome e comportamento no código vigente.

| Ordem | Componente | Contratos e exemplos a verificar |
| :-- | :-- | :-- |
| 1 | `teleutils.core.extractors.schemas` | Schemas junto à extração, `CDRTextSchema`, `CDRParquetSchema`, `resolve_cdr_schema` e extensão dos catálogos sem alterar os padrões. |
| 1 | `teleutils.core.extractors` | `CDRParquetExtractor` e `CDRTextExtractor`: diferenças entre caminho ou lista e pasta com máscara, metadados, `extract`, `extract_dataframe`, escrita e retorno `None`. |
| 2 | `teleutils.core.transformers` | `CDRTransformer`, métodos por layout, entrada por Parquet ou DataFrame, identidade de sessão no modo direto, destino, particionamento e sobrescrita. |
| 3 | `teleutils.core.orchestrators` | `load_etl_configs`, `list_databricks_files`, `build_config_paths` e `ConfigPaths`: JSON, caminhos aceitos, volumes, filtros, recursão, datasets Parquet e planejamento local ou Databricks. |
| 3 | Execução e resultados | `run_etl`, `run_etl_item`, `materialize_intermediate`, `base_folder` e `week_dir`; tratamento de `ETLReport`, `ETLItemResult`, estados, etapas, mensagens e `print_etl_report`. |
| 4 | `teleutils.core.loaders` | `TrinoLoader.upsert_iceberg`, requisitos do catálogo, carga inicial, recarga por origem, consistência e limites das garantias de persistência. |
| 5 | Auxiliares | `teleutils.preprocessing`, `extract_number` com e sem limpeza opcional, `is_valid_cnpj`, utilitários e scripts ativos, com opções e configurações reais. |

Verifique se classes e métodos estão agrupados no módulo correto, com requisitos, erros e efeitos colaterais em locais coerentes. Não imponha a ordem da referência a guias especializados em uma única tarefa.

Procure exemplos de uso independente e de fluxo combinado ao final da camada de carga, antes dos auxiliares. Verifique se distinguem extração e transformação manuais da alternativa com `run_etl`, conferem o resultado antes de prosseguir e apresentam a carga como ação explícita e opcional. Não confunda o Parquet final com a tabela Iceberg.

### README, guias e navegação

* Compare requisitos, comandos, dependências, variáveis, chaves de configuração, caminhos e opções com os arquivos e pontos de entrada reais. Confira se o início rápido permite verificar a instalação sem depender de premissas ocultas.
* Confira se a visão geral, a tabela de componentes, o diagrama Mermaid e “Como usar” distinguem coordenação de execução e etapas opcionais de obrigatórias. Compare o catálogo de variantes e suas contagens com os registros ativos, sem contar aliases em duplicidade.
* Verifique se o README prioriza os fluxos principais, deixa detalhes extensos na referência e aponta para os guias públicos relevantes. Diferencie uma preferência de redação de uma falha que impede o uso.
* Confira títulos, níveis, sumários, links de retorno, âncoras compatíveis com GitHub, referências cruzadas, caminhos relativos, tabelas e blocos de código fechados com linguagem indicada. Resolva os caminhos a partir do arquivo que contém o link. Não declare um link externo quebrado apenas porque não foi acessado.
* Confira localmente se o badge DeepWiki é a única referência ao serviço no README e ocupa a primeira linha. Verifique referências indevidas a relatórios e documentos depreciados. Não classifique automaticamente todo link interno preexistente como indevido.
* Verifique o uso de português brasileiro nas explicações e de identificadores em inglês nos exemplos, sem exigir a tradução de nomes reais da API.

## 4. Auditoria dos exemplos

Associe cada exemplo ao documento, à seção e à interface que demonstra. Verifique todos os exemplos em escopo, não apenas uma amostra. Se isso não for possível, identifique os blocos não verificados e limite a conclusão.

* Na referência, procure pelo menos um exemplo por API relevante, imediatamente após o contrato. Um bloco pode cobrir várias interfaces se mostrar seu uso. Justifique dispensas apenas para interfaces autoexplicativas ou sem uso direto.
* Verifique se o exemplo é mínimo, autocontido e adaptável, com imports públicos, variáveis definidas, pré-requisitos e dados fictícios. No README, considere as premissas comuns declaradas antes dos blocos. Não exija que o README reproduza toda a referência.
* Confira se exemplos combinados aparecem na última camada envolvida e não sugerem dependências inexistentes. Não aceite valores de saída, contagens ou tempos apresentados como garantidos sem evidência.
* Não reproduza no relatório credenciais, dados sensíveis ou endpoints reais encontrados. Indique apenas a localização e o problema.

Registre separadamente o **resultado** e o **nível de verificação** de cada bloco:

| Nível | Evidência necessária |
| :-- | :-- |
| Inspeção estática | Comparação com o código, formatos e premissas do trecho. Identifique fragmentos ilustrativos que não são programas completos. |
| Sintaxe | `ast.parse` para Python, parser JSON ou `bash -n` para Bash, conforme aplicável. Sintaxe válida não comprova que a chamada funciona. |
| Imports e assinaturas | Verificação dos imports públicos e das chamadas contra as assinaturas reais, inclusive argumentos nomeados. Distinga inspeção do código de importação efetiva. |
| Execução local | Execução controlada com dados sintéticos e conferência dos resultados, incluindo Spark local quando disponível e seguro. Informe adaptações e não atribua ao trecho original o resultado de uma versão corrigida. |

Inspecione o conteúdo antes de executar qualquer trecho. Execute exemplos locais seguros em diretório temporário externo ao repositório. Não execute comandos de instalação, transferência, exclusão ou escrita em destinos reais. Não use credenciais, dados reais, volumes remotos, serviços externos ou catálogos de produção. Remova somente os artefatos temporários criados pela auditoria.

Quando a execução exigir infraestrutura indisponível, verifique até o nível seguro possível, consulte os testes pertinentes e registre a limitação. Não confunda falta de ambiente com defeito do exemplo, nem teste correlato com execução do bloco. Nunca corrija o exemplo no documento auditado.

## 5. Classificação e evidências

Classifique cada interface uma única vez pelo problema confirmado mais grave: **incorreta** (contradição), **não documentada** (sem contrato), **parcial** (omissão relevante, inclusive exemplo obrigatório ausente), **não verificável** (evidência insuficiente para concluir) ou **confirmada**. Conte separadamente interfaces documentadas sem correspondente no código. Não some exemplos, aliases e achados ao total de interfaces implementadas.

Use gravidade **alta** para orientação que possa causar perda de dados, escrita indevida ou inviabilizar o fluxo principal; **média** para erros de contrato, exemplos inválidos ou omissões que prejudiquem o uso; **baixa** para problemas localizados de clareza, estrutura ou navegação. Registre sugestões opcionais e incertezas à parte, sem inflar a contagem de erros.

Para cada achado, informe identificador, gravidade, documento e seção ou linha, afirmação ou ausência, evidência no código (`arquivo:linha` e símbolo), impacto e correção documental recomendada. Para problemas exclusivamente editoriais, cite a regra e o trecho correspondente. Para omissões, indique onde procurou e onde o conteúdo deveria estar. Agrupe ocorrências da mesma causa sem perder suas localizações.

## 6. Relatório e conclusão

Produza em `docs/internal_auditar_documentacao_tecnica.md` uma fotografia da execução atual, sem repetir conclusões antigas como evidência. Use esta estrutura:

1. **Resumo executivo:** revisão, estado local, escopo, resultado, totais por classificação e gravidade.
2. **Cobertura documental:** tabela `Documento | Escopo | Situação | Evidências ou limitações`, incluindo ausências, exclusões e verificações parciais.
3. **Arquitetura e API:** ordem encontrada, relações confirmadas e tabela `Interface pública | Contrato no código | Seção documentada | Classificação | Achados`. Liste à parte referências sem implementação.
4. **Exemplos:** tabela `Documento e seção | API ou fluxo | Situação | Nível alcançado | Evidência ou limitação`. Inclua exemplos ausentes e dispensas justificadas. Diferencie blocos únicos de interfaces cobertas.
5. **Achados priorizados:** detalhe as divergências de contratos, exemplos, guias, README e navegação conforme a seção 5. Informe explicitamente quando não houver achados confirmados.
6. **Itens confirmados e pendências:** registre acertos, ambiguidades, verificações não realizadas, comandos efetivamente executados e recomendações para a próxima revisão.

Escolha o resultado geral:

* **Necessita correções:** há achado de gravidade alta ou média, inclusive se a cobertura for parcial.
* **Inconclusiva:** sem achado alto ou médio, mas faltam evidências essenciais para avaliar a documentação principal.
* **Aprovada com ressalvas:** há apenas achados baixos ou limitações não impeditivas.
* **Aprovada:** cobertura aplicável concluída, sem divergências ou pendências relevantes.

Antes de concluir, reconcilie os totais com as tabelas, confira referências e identificadores dos achados e verifique que a execução não alterou arquivos além do relatório. Preserve alterações locais preexistentes. Na resposta ao usuário, indique o relatório, o resultado, a cobertura, os principais achados e os limites da verificação. Não afirme que a documentação foi corrigida.
