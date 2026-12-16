# Relatório de auditoria pré-PR — teleutils

## 1. Resumo executivo

**READY WITH RESERVATIONS.** A validação da cópia do Databricks agora rejeita truncamento com contagem de entradas preservada. As correções de CSV com `_metadata` e de isolamento do manifesto por lote passaram nos casos cobertos. Foram reproduzidas ressalvas no tratamento de listagem JSON inesperada, de manifesto alternativo gravado parcialmente e de nomes de coluna com caixa diferente. Passaram 676 testes Python e 37 Bats; o Databricks real não foi usado.

| Severidade | Quantidade |
| :-- | --: |
| Crítico | 0 |
| Alto | 0 |
| Médio | 3 |
| Baixo | 1 |
| Informativo | 0 |

## 2. Escopo da auditoria

- **Origem:** `dev`, HEAD `2efb8093c33d7375a307dd72e15f818915b74bc2`, 12 commits à frente da referência local `origin/dev`. **Destino:** `main`, usando `origin/main` conforme solicitado. A base retornada por `git merge-base HEAD origin/main` foi `1bd59deece6b9212b70b6efad62049566a82443d`, também a ponta de `main` local. Sem `fetch`, a atualidade da referência remota local não foi confirmada.
- **Diff desde o ancestral comum:** 384 commits, 108 caminhos (81 adições, 14 modificações, 12 remoções e 1 renomeação), 34.987 inserções e 4.984 remoções. O inventário inclui extratores, catálogos de layouts, transformadores, orquestração, pré-processamento, remoções da API 0.2.0, manifesto e lock, scripts, testes, documentação, exemplos e configuração de desenvolvimento. Inclui os contratos públicos e as configurações preexistentes de qualidade e CI.
- **Reauditoria:** desde `295213c`, três commits modificaram 11 caminhos: os dois scripts de cópia, as duas suítes Bats e o novo simulador, o leitor CSV e seu auxiliar, os testes de metadados e três documentos técnicos. A inspeção concentrou-se nessas mudanças, nas regressões anteriores e nos contratos e chamadores diretamente afetados. As conclusões anteriores foram usadas como contexto, não como resultados das execuções atuais.
- **Alterações locais:** no início, apenas `docs/internal_relatorio_pre_pr.md` estava modificado e fora do índice. Não havia mudanças no índice nem arquivos novos não ignorados. Apenas este relatório foi substituído.
- **Ambiente e limites:** Python mínimo declarado 3.9; verificação em Python 3.9.25 e PySpark 3.5.5 local, com o pacote importado de `src`. O projeto usa uv, backend `uv_build`, pytest, Bats e hooks de qualidade; não tem CLI Python. Sem rede externa, instalação, volumes reais ou credenciais. A inspeção não certificou linha a linha as regras dos 17 layouts, a linhagem completa, a execução dos notebooks, consumidores externos da API 0.2.0, a distribuição da 0.3.0 ou uma matriz de versões.

## 3. Verificações realizadas

| Verificação | Comando / método | Situação | Resultado / observação |
| :-- | :-- | :-- | :-- |
| Escopo e origem | `git branch`, `git merge-base HEAD origin/main`, `git diff --name-status`, `git diff --stat`, `git log --oneline`, `git blame` | Executado e aprovado | Base, contagens e origem verificadas com referências locais. |
| Python e Spark | `timeout 180 .venv/bin/python -m pytest -p no:cacheprovider --basetemp=<tmp>/pytest -q <repo>/tests --ignore=<repo>/tests/notebooks --ignore=<repo>/tests/test_databricks_integration.py` | Executado e aprovado | Saída 0; **676 passaram em 72,86 s**. Spark `local[2]` no loopback, sem gateway remoto ou plugins externos. Diretório corrente e temporários fora do repositório. Inclui CSV com `_metadata` físico em minúsculas. |
| Bats | `timeout 60 bats --tap tests/shell/copy_cdr_to_local.bats tests/shell/copy_from_databricks.bats` | Executado e aprovado | Saída 0; **37 passaram** (25 semanal, 12 Databricks). Confirmam bloqueio de truncamento em arquivo isolado e membro de dataset, preservação de destino concorrente e isolamento da perda de manifesto quando o registro alternativo é gravado. |
| ShellCheck e sintaxe | `shellcheck -x scripts/copy_cdr_to_local.sh scripts/copy_from_databricks.sh tests/shell/fake_databricks.sh`; `bash -n` nos três arquivos | Executado e aprovado | Saída 0 em todas as verificações. |
| Imports e formatação Python | `.venv/bin/ruff check --select I --no-cache src tests --exclude tests/notebooks`; `.venv/bin/ruff format --check --no-cache src tests --exclude tests/notebooks` | Executado e aprovado | Saída 0 nos dois; 38 arquivos formatados. Ruff 0.16.9 disponível; o hook não foi executado com sua versão fixada. |
| Manifesto e lock | `UV_NO_CACHE=1 UV_OFFLINE=1 uv lock --check --offline --no-python-downloads` | Executado e aprovado | Saída 0; 160 pacotes na resolução. Não equivale a uma instalação limpa. |
| Catálogos e API | `.venv/bin/python -B` com import dos catálogos e consulta de `transform_<schema>`; leitura dos contratos públicos afetados | Executado e aprovado no recorte | 6 layouts Parquet e 11 texto, sem chaves em comum, todos com método de transformação correspondente. Quebras deliberadas da 0.2.0 estão no changelog. |
| Resposta de listagem sem `name` | `bash scripts/copy_from_databricks.sh --from dbfs:/synthetic --to <tmp>/invalid` com CLI simulada | Executado e reprovado | O simulador forneceu JSON válido sem um campo obrigatório. O script saiu 0, `SUCCESS`, `failures: 0`, `files_copied: 0`. Ver COR-01. |
| Registro alternativo parcial | `bash scripts/copy_cdr_to_local.sh` com fixture Bats, `mv` instrumentado e `printf` que gravou só a primeira chave de `lost.*` e retornou 1 | Executado e reprovado | O script saiu 1 com `PARTIAL_SUCCESS`; os três arquivos foram preservados, mas reportou `files_unconfirmed: 2` e `files_existing: 1`. Ver OBS-01. |
| CSV com `_METADATA` | `.venv/bin/python` com Spark `local[2]` e CSVs sintéticos usando `CDRTextExtractor.extract_dataframe` | Executado e reprovado para `_METADATA` | Com `spark.sql.caseSensitive=false`, `_metadata` retornou o valor e `records.csv`; `_METADATA` falhou com `INVALID_EXTRACT_BASE_FIELD_TYPE`. A sonda saiu 0 ao registrar a exceção capturada. Ver COR-02. |
| Inventário com barra invertida literal | `bash scripts/copy_from_databricks.sh` com fixture local e arquivo cujo nome contém `\` | Executado e reprovado no caso sintético | A cópia desse dataset foi recusada, embora a árvore local simulada tenha sido copiada. Saída 1, `PARTIAL_SUCCESS`; o outro dataset foi publicado. Ver COR-03. |
| Segurança estática | Inspeção dirigida das fronteiras de E/S, estágios e entradas; busca de assinaturas de credenciais em código, scripts, exemplos e testes | Executado no recorte | Nenhuma correspondência nos padrões consultados; não equivale a varredura completa de segredos ou CVEs. |
| Integração real e notebooks | — | Não executado | CLI Databricks não instalada e testes reais exigem runtime, volume ou autenticação; notebooks dependem de dados e ambientes próprios. |
| Mypy, nbstripout e build | — | Não executado | Ferramentas/backends indisponíveis. Não foram instalados. Não foi executado `pre-commit run`, que pode instalar dependências e editar arquivos. |
| CI remota e CVEs | — | Não executado | Exigem serviços externos. A configuração GitLab versionada é de espelhamento agendado, não um gate de testes; não há workflow GitHub versionado. |
| Estado do repositório | `git status --porcelain=v1 --untracked-files=all`, também com `--ignored=matching` | Executado e aprovado | Antes das verificações e antes de gravar, a mesma única entrada não ignorada: ` M docs/internal_relatorio_pre_pr.md`. As entradas ignoradas examinadas também permaneceram as mesmas. |

## 4. Achados técnicos

#### COR-01 — Listagem JSON incompatível é reportada como origem vazia

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Correção / Observabilidade |
| Localização | [copy_from_databricks.sh:251](../scripts/copy_from_databricks.sh#L251), `list_source` |
| Confiança | Alta para a resposta simulada; compatibilidade com versões reais da CLI não verificada |
| Origem | Introduzido no PR por `a6c227a` |

- **Evidência:** o `jq` gera um campo vazio para `.name` ausente e o laço simplesmente pula a entrada. A CLI simulada retornou 0 e listou um registro de diretório com `path`, `is_directory` e `size`, mas sem `name`. O script avisou `No .parquet item found`, finalizou `SUCCESS` e retornou 0.
- **Impacto e cenário:** uma resposta estruturalmente incompatível pode fazer a rotina não copiar itens e reportar sucesso. O caso observado não implica que a CLI real emita essa resposta; demonstra que ela não é distinguida de `[]`.
- **Recomendação e validação:** validar o formato do JSON e os campos obrigatórios antes de descobrir ou inventariar itens. Testar `[]` como origem vazia bem-sucedida e uma entrada sem `name` como erro, com saída não zero.

#### COR-02 — Coluna física `_METADATA` ainda oculta os metadados virtuais no Spark

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Correção |
| Localização | [text_extractors.py:349](../src/teleutils/core/extractors/text_extractors.py#L349) |
| Confiança | Alta |
| Origem | Introduzido no PR ao passar a usar `_metadata.file_path`; `0076f82` corrige apenas a grafia exata `_metadata` |

- **Evidência:** o Python verifica a presença do nome com comparação exata, mas a sessão Spark usada resolve colunas sem distinguir caixa. Com o mesmo conteúdo e layout, `_metadata` funcionou, enquanto `_METADATA` falhou com `INVALID_EXTRACT_BASE_FIELD_TYPE`.
- **Impacto e cenário:** um CSV personalizado válido falha no Spark local com a resolução sem distinção de caixa; as três informações de negócio explícitas não evitam a falha. A limitação documentada de `input_file_name()` no Unity Catalog é distinta e não foi verificada em runtime real.
- **Recomendação e validação:** alinhar a detecção à resolução de nomes da sessão Spark. Cobrir o cabeçalho com caixa diferente nas duas configurações de sensibilidade, verificando valor e `arquivo_origem`.

#### OBS-01 — Registro alternativo parcial conta arquivo publicado como preexistente

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Observabilidade / Recursos |
| Localização | [copy_cdr_to_local.sh:1146](../scripts/copy_cdr_to_local.sh#L1146) e [copy_cdr_to_local.sh:1290](../scripts/copy_cdr_to_local.sh#L1290) |
| Confiança | Alta |
| Origem | Introduzido no PR por `2efb809` |

- **Evidência:** `lost.<lote>` é escrito diretamente, a falha é ignorada, e a verificação considera qualquer arquivo regular `lost.*` como registro disponível. Na simulação, o manifesto principal não pôde ser escrito e a gravação alternativa terminou após a primeira chave. Dos três arquivos efetivamente publicados, dois foram contabilizados como incertos e um como preexistente.
- **Impacto e cenário:** falha de escrita após criação ou gravação parcial do marcador pode impedir a aplicação da regra conservadora. O conteúdo é preservado e a execução retorna erro, mas a contagem comunica origem incorreta para alguns arquivos.
- **Recomendação e validação:** só disponibilizar o marcador no nome final depois de gravá-lo completamente, ou validar sua completude antes de contá-lo. Simular falha após a primeira chave de um lote com dois arquivos; nenhum arquivo sem confirmação deve ser contado como preexistente.

#### COR-03 — Inventário remoto e local codificam nomes de modo diferente

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Correção / Compatibilidade |
| Localização | [copy_from_databricks.sh:282](../scripts/copy_from_databricks.sh#L282) e [copy_from_databricks.sh:329](../scripts/copy_from_databricks.sh#L329) |
| Confiança | Alta para a fixture local; admissibilidade do nome em Unity Catalog não verificada |
| Origem | Introduzido no PR por `a6c227a` |

- **Evidência e impacto:** `jq @tsv` escapa a barra invertida, mas `read -r` mantém o escape e `find -printf` usa o nome local. Com um arquivo contendo barra invertida literal, o inventário divergiu após uma cópia local completa. O script recusou o item, sem publicar conteúdo incorreto.
- **Recomendação e validação:** adotar uma codificação comum sem perda nos dois inventários ou rejeitar explicitamente nomes fora do contrato comprovado do volume. Testar percurso, nome e tamanho de uma entrada que exige escape.

## 5. Riscos residuais

- O achado alto anterior de truncamento não se reproduziu nas novas regressões com caminhos e tamanhos divergentes. A comparação por tamanho não detecta alteração de conteúdo de mesmo tamanho e não substitui verificação por checksum.
- O estado do CSV `_metadata` em Unity Catalog continua limitado pelo uso de `input_file_name()` e está documentado. O contrato JSON e os comandos da CLI real não foram verificados; os Bats usam o simulador versionado.
- Não houve benchmark para o inventário recursivo, que faz uma chamada de listagem por diretório, nem para as ações Spark de validação de metadados e agregação de data de referência.

## 6. Recomendações

- **A. Obrigatórias antes do PR:** nenhuma pelos critérios de severidade e pelas verificações essenciais no recorte local.
- **B. Recomendáveis antes do PR:** rejeitar JSON incompatível (COR-01), garantir completude do registro alternativo (OBS-01) e alinhar o tratamento dos nomes de coluna à resolução do Spark (COR-02).
- **C. Melhorias futuras, não bloqueantes:** uniformizar a representação de nomes do inventário (COR-03), validar o contrato com CLI e volume autorizados e testar o empacotamento da 0.3.0 em ambiente limpo.

## 7. Checklist de prontidão

| Item | Situação | Base |
| :-- | :-- | :-- |
| Correção funcional verificada | APROVADO nos cenários principais locais | Regressões anteriores cobertas; casos de borda reproduzidos em COR-01 a COR-03 e OBS-01. |
| Testes relevantes aprovados | APROVADO nas suítes locais | 676 pytest e 37 Bats; sondas adicionais reprovadas registradas à parte. |
| Segurança avaliada | NÃO VERIFICADO integralmente | Inspeção dirigida, sem consulta externa de CVEs nem validação em infraestrutura real. |
| Dependências verificadas | APROVADO no manifesto e lock | `uv lock --check` offline; distribuição e instalação limpa não verificadas. |
| Documentação consistente | APROVADO no recorte | Guia e código descrevem o inventário e a regra de fallback; OBS-01 é desvio da implementação em falha parcial de escrita. |
| Interfaces públicas verificadas | APROVADO no recorte local, com ressalva | Catálogos resolvidos e quebras deliberadas documentadas; COR-02 limita CSV personalizado. |
| Compatibilidade avaliada | NÃO VERIFICADO integralmente | Ambiente local mínimo de Python validado; sem matriz nem CLI real. |
| CI/CD verificado | NÃO VERIFICADO | Configuração lida, execução remota fora do escopo autorizado. |
| Ausência de arquivos indevidos | APROVADO no estado local | Nenhuma alteração causada pela auditoria além do relatório. |
| Ausência de problemas bloqueantes | APROVADO no recorte | Nenhuma ocorrência alta ou crítica demonstrada; três ressalvas médias e uma baixa. |

## 8. Parecer final

**READY WITH RESERVATIONS**

O caso bloqueante anterior passou nas regressões locais: uma cópia com tamanho divergente não é publicada mesmo quando a quantidade de entradas é preservada. As ressalvas atuais são condicionais ou restritas a entradas específicas e não invalidam o fluxo principal verificado. O parecer não certifica o Databricks real, o empacotamento nem toda a matriz de compatibilidade.
