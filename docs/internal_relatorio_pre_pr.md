# Relatório de auditoria pré-PR — teleutils

## 1. Resumo executivo

**READY WITH RESERVATIONS.** As quatro correções da auditoria anterior passaram nos cenários de regressão. Restam três ressalvas: uma resposta sem JSON ainda é tratada como listagem vazia, um nome terminado em quebra de linha pode causar rejeição indevida, e o simulador oculta algumas falhas de E/S. Passaram 680 testes Python locais e 42 Bats; o Databricks real não foi usado.

| Severidade | Quantidade |
| :-- | --: |
| Crítico | 0 |
| Alto | 0 |
| Médio | 1 |
| Baixo | 2 |
| Informativo | 0 |

## 2. Escopo da auditoria

- **Origem:** `dev`, HEAD `e2d32963a2efca8542dff11e498f4fcdd52f01e8`, 14 commits à frente da referência local `origin/dev`. **Destino:** `main`, usando `origin/main` conforme solicitado. `git merge-base HEAD origin/main` retornou `1bd59deece6b9212b70b6efad62049566a82443d`, também a ponta de `main` local. Sem `fetch`, não foi confirmada a atualidade da referência remota local.
- **Diff desde o ancestral comum:** 386 commits; 108 caminhos (81 adições, 14 modificações, 12 remoções e 1 renomeação), 35.055 inserções e 4.984 remoções. Inclui 32 caminhos do pacote Python, 3 de scripts e configuração de cópia, 36 de testes, além de documentação, exemplos, manifesto, lock e configuração de desenvolvimento. Foram considerados os contratos públicos e as configurações preexistentes de qualidade e CI.
- **Reauditoria:** desde `2efb809`, mudaram 11 caminhos: relatório anterior, guia de scripts, dois scripts de cópia, três módulos dos extratores, duas suítes Bats, simulador e testes de metadados. A inspeção concentrou-se nessas mudanças, nas regressões anteriores e nos contratos e chamadores diretamente afetados. O anexo do simulador foi consultado como referência e permaneceu intocado.
- **Alterações locais:** no início não havia mudanças rastreadas, no índice ou arquivos novos não ignorados. Apenas este relatório passou a estar modificado ao final.
- **Ambiente e limites:** Python mínimo declarado 3.9; verificação em Python 3.9.25 e PySpark 3.5.5 local, importando o pacote de `src`. O projeto usa uv, backend `uv_build`, pytest, Bats e hooks de qualidade; não tem CLI Python. Sem rede externa, instalação, volumes reais ou credenciais. A auditoria não certificou linha a linha as regras dos 17 layouts, toda a linhagem, notebooks, consumidores externos da API 0.2.0, a distribuição 0.3.0 ou uma matriz de versões.

## 3. Verificações realizadas

| Verificação | Comando / método | Situação | Resultado / observação |
| :-- | :-- | :-- | :-- |
| Escopo e origem | `git branch`, `git merge-base HEAD origin/main`, `git diff --name-status`, `git diff --stat`, `git log --oneline`, `git blame` | Executado e aprovado | Base, contagens e origem verificadas com referências locais. |
| Python e Spark | `timeout 180 .venv/bin/python -m pytest -p no:cacheprovider --basetemp=<tmp>/pytest -q <repo>/tests --ignore=<repo>/tests/notebooks --ignore=<repo>/tests/test_databricks_integration.py` | Executado e aprovado | Saída 0; **680 testes passaram em 82,78 s**. Spark `local[2]` no loopback, sem gateway remoto ou plugins externos. Inclui cabeçalhos `_metadata` e `_METADATA` nas duas configurações de sensibilidade a caixa. |
| Bats | `timeout 60 bats --tap tests/shell/copy_cdr_to_local.bats tests/shell/copy_from_databricks.bats` | Executado e aprovado | Saída 0; **42 testes passaram** (26 semanais, 16 Databricks). Inclui falha parcial no marcador, JSON sem `name`, objeto no lugar de array, array vazio e nome com barra invertida. Também passaram as regressões de publicação concorrente e truncamento. |
| ShellCheck e sintaxe | `shellcheck -x scripts/copy_cdr_to_local.sh scripts/copy_from_databricks.sh tests/shell/fake_databricks.sh`; `bash -n` nos três arquivos | Executado e aprovado | Saída 0 em todas as verificações. |
| Imports e formatação Python | `.venv/bin/ruff check --select I --no-cache src tests --exclude tests/notebooks`; `.venv/bin/ruff format --check --no-cache src tests --exclude tests/notebooks` | Executado e aprovado | Saída 0 nos dois; 38 arquivos formatados. A versão instalada foi usada em vez de executar o hook fixado. |
| Manifesto e lock | `UV_NO_CACHE=1 UV_OFFLINE=1 uv lock --check --offline --no-python-downloads` | Executado e aprovado | Saída 0; 160 pacotes na resolução. Não equivale a uma instalação limpa. |
| Catálogos e API | `.venv/bin/python -B` com import dos catálogos e consulta de `transform_<schema>`; leitura dos contratos públicos afetados | Executado e aprovado no recorte | 6 layouts Parquet e 11 texto, sem chaves em comum, todos com método correspondente. Quebras deliberadas da 0.2.0 constam do changelog. |
| Saída ausente da CLI | `bash scripts/copy_from_databricks.sh` com `FAKE_LS_JSON` configurada para `[]`, string vazia e `{` | Executado e reprovado para string vazia | Saídas 0, 0 e 1, respectivamente. String vazia produziu `SUCCESS`, `failures: 0`. Ver COR-01. |
| Nome com quebra de linha final | `bash scripts/copy_from_databricks.sh` com CLI simulada por função, JSON produzido por `jq` e cópia real sobre arquivos temporários | Executado e reprovado no caso sintético | A cópia para o estágio terminou com 0, mas o script rejeitou o inventário e retornou 1. Ver COR-02. |
| Simulador com origem inexistente | `bash tests/shell/fake_databricks.sh fs cp -r <origem-inexistente> <destino>` e `bash tests/shell/fake_databricks.sh fs ls -o json <origem-inexistente>` | Executado e reprovado | `cp` e `find` emitiram erro; o simulador saiu 0 nos dois comandos. Na listagem, também emitiu `[]`. Ver TST-01. |
| Segurança estática | Inspeção dirigida das fronteiras de E/S e dos arquivos temporários; busca por assinaturas de credenciais em scripts, código, exemplos e testes | Executado no recorte | Nenhuma correspondência nos padrões consultados; não equivale a uma varredura completa de segredos ou CVEs. |
| Integração real e notebooks | — | Não executado | CLI Databricks indisponível e testes reais exigem runtime, volume ou autenticação; notebooks dependem de dados e ambientes próprios. |
| Mypy, nbstripout e build | — | Não executado | Ferramentas/backends indisponíveis. Não foram instalados. Não foi executado `pre-commit run`, que pode instalar dependências e editar arquivos. |
| CI remota e CVEs | — | Não executado | Exigem serviços externos. O GitLab versionado configura espelhamento, não um gate de testes; não há workflow GitHub versionado. |
| Estado do repositório | `git status --porcelain=v1 --untracked-files=all`, também com `--ignored=matching` | Executado e aprovado | O estado inicial e o final antes de gravar eram limpos. As entradas ignoradas examinadas permaneceram iguais. |

## 4. Achados técnicos

#### COR-01 — Saída da CLI sem documento JSON é aceita como origem vazia

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Correção / Observabilidade |
| Localização | [copy_from_databricks.sh:258](../scripts/copy_from_databricks.sh#L258), `list_rows`; [teleutils_scripts.md:132](teleutils_scripts.md#cópia-do-databricks) |
| Confiança | Alta para a resposta simulada; comportamento da CLI real não verificado |
| Origem | Introduzido no PR; persiste na validação de `e2d3296` |

- **Evidência:** `jq` sem documento de entrada não executa o filtro nem retorna erro. A sonda simulou saída vazia com código 0 e obteve `No .parquet item found`, `SUCCESS` e `failures: 0`, iguais aos do controle `[]`. Um documento incompleto (`{`) foi rejeitado.
- **Impacto e cenário:** se a CLI retornar sucesso sem emitir o documento, uma execução automatizada não distingue essa falha da ausência legítima de itens. Não foi demonstrado que a CLI real apresente esse comportamento.
- **Recomendação e validação:** exigir exatamente um documento JSON e validar que seja um array, mesmo quando não tem entradas. Cobrir stdout vazio ou composto só de espaços como erro, mantendo `[]` como sucesso.

#### COR-02 — Quebra de linha final no nome de entrada altera o inventário remoto

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Correção / Compatibilidade |
| Localização | [copy_from_databricks.sh:290](../scripts/copy_from_databricks.sh#L290), `decode_tsv`; chamadas nas [linhas 323](../scripts/copy_from_databricks.sh#L323) e [350](../scripts/copy_from_databricks.sh#L350) |
| Confiança | Alta no sistema de arquivos local; admissibilidade desses nomes em Unity Catalog não verificada |
| Origem | Introduzido no PR em `e2d3296` |

- **Evidência e impacto:** a substituição de comando remove as quebras de linha finais da saída de `decode_tsv`. Um arquivo sintético cujo nome terminava em quebra de linha foi copiado integralmente para o estágio, mas o inventário divergiu e a publicação foi recusada. O guia declara suporte a nomes com quebra de linha, e a regressão de barra invertida não cobre esse caso.
- **Recomendação e validação:** preservar os bytes finais do nome e usar delimitação inequívoca nos dois inventários, ou limitar e documentar os nomes aceitos. Testar uma entrada terminada em quebra de linha, verificando nome e tamanho no destino ou erro explícito de nome não suportado.

#### TST-01 — O simulador retorna sucesso após falhas reais de `cp` e `find`

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Testes |
| Localização | [fake_databricks.sh:11](../tests/shell/fake_databricks.sh#L11) e [fake_databricks.sh:20](../tests/shell/fake_databricks.sh#L20) |
| Confiança | Alta |
| Origem | Introduzido no PR com o simulador (`a6c227a`); persistente em `e2d3296` |

- **Evidência e impacto:** a listagem retorna o status de `jq`, mesmo quando `find` falha. O ramo de cópia continua após erro em `cp` e também pode sair com 0. Com uma origem temporária inexistente, ambos os comandos simulados retornaram 0, e a listagem produziu `[]`. Isso pode fazer testes de falha operacional exercitarem o caminho errado.
- **Recomendação e validação:** propagar falhas do pipeline e encerrar em erro de `cp`, mantendo as injeções explícitas. Confirmar que listagem e cópia de origem inexistente retornem códigos não zero; reexecutar os Bats.

## 5. Riscos residuais

- As quatro ressalvas anteriores passaram nos cenários agora cobertos: entrada sem `name`, variantes do cabeçalho `_metadata` nas duas configurações Spark, falha parcial do marcador e barra invertida literal. COR-01 e COR-02 identificam variantes não cobertas.
- Comparar tamanho e inventário não detecta alteração de conteúdo de mesmo tamanho. O contrato efetivo da CLI e `input_file_name()` em Unity Catalog não foram verificados; a limitação do fallback nesse ambiente está documentada.
- Nenhum benchmark mediu a listagem recursiva por diretório nem as ações Spark de metadados e agregação. Não há evidência para classificar degradação de desempenho.

## 6. Recomendações

- **A. Obrigatórias antes do PR:** nenhuma pelos critérios de severidade no recorte local.
- **B. Recomendáveis antes do PR:** distinguir resposta ausente de um array vazio (COR-01); alinhar o tratamento dos nomes de entrada à documentação (COR-02) e propagar falhas no simulador (TST-01).
- **C. Melhorias futuras, não bloqueantes:** validar a instalação limpa da 0.3.0 e o contrato da CLI com volume autorizado.

## 7. Checklist de prontidão

| Item | Situação | Base |
| :-- | :-- | :-- |
| Correção funcional verificada | APROVADO nos cenários principais locais | Regressões passaram; COR-01 e COR-02 são casos adicionais reproduzidos. |
| Testes relevantes aprovados | APROVADO nas suítes locais | 680 pytest e 42 Bats; falhas das sondas registradas separadamente. |
| Segurança avaliada | NÃO VERIFICADO integralmente | Inspeção estática dirigida, sem consulta externa de CVEs ou ambiente real. |
| Dependências verificadas | APROVADO no manifesto e lock | Verificação offline; instalação limpa e distribuição não verificadas. |
| Documentação consistente | REPROVADO no recorte de borda | COR-01 e COR-02 contradizem as garantias do guia. |
| Interfaces públicas verificadas | APROVADO no recorte local | Catálogos, regressões de metadados e changelog; CLI real não verificada. |
| Compatibilidade avaliada | NÃO VERIFICADO integralmente | Python 3.9.25, Spark 3.5.5 e ferramentas locais; sem matriz de versões. |
| CI/CD verificado | NÃO VERIFICADO | Configuração lida, execução remota fora do escopo autorizado. |
| Ausência de arquivos indevidos | APROVADO | Estado inicial e final limpos antes de gravar o único relatório. |
| Ausência de problemas bloqueantes | APROVADO no recorte | Nenhum achado alto ou crítico demonstrado. |

## 8. Parecer final

**READY WITH RESERVATIONS**

As suítes locais e as regressões anteriores passaram. O risco mais relevante restante é declarar sucesso quando a CLI não emite documento JSON (COR-01); o cenário foi reproduzido apenas com a CLI simulada. COR-02 e TST-01 não comprometem os fluxos principais verificados. O parecer não certifica o runtime Databricks nem o empacotamento.
