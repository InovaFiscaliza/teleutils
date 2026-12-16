# Relatório de auditoria pré-PR — teleutils

## 1. Resumo executivo

**NOT READY.** A suíte de testes local falha em 1 de 646 casos executados por um teste desatualizado após a renomeação de `nu_referencia` para `co_referencia` (TST-01). Isso torna `REPROVADO` o item essencial "testes relevantes aprovados". A correção é pontual e o código de produção do loader está correto.
Também há três ressalvas médias: `teleutils.robocalls` deixou de ser importável (COR-01) e houve quebras da API pública em relação a `v0.2.0` sem nota de migração (PR-01).
Não foram encontrados defeitos críticos ou altos no pipeline de extração, transformação, orquestração ou carga. Limitações: mypy indisponível; integrações Databricks/Iceberg e CI remota não executadas.

| Severidade | Quantidade |
| :-- | --: |
| Crítico | 0 |
| Alto | 0 |
| Médio | 3 |
| Baixo | 5 |
| Informativo | 1 |

## 2. Escopo da auditoria

- **Branch analisado:** `dev`, HEAD `7cdac80`.
- **Referência de comparação:** `origin/main` (`0b43962`, tag `v0.2.0`), informada pelo usuário. Base `git merge-base origin/main dev` = `0b43962`; `dev` contém 368 commits além da base e `origin/main` não tem commits fora de `dev`. Não houve `fetch`: as referências remotas podem estar desatualizadas.
- **Arquivos avaliados:** 118 arquivos no diff `origin/main...dev` (+37.696 / −5.738 linhas).
  - Código: `src/teleutils/` — extractors (novos `parquet_extractors.py`, `_extractors_utils.py`, pacote `schemas/`), transformers (novo `transformers.py`, `base_transformer.py` reescrito), novos `orchestrators/` e `loaders/`, `_config.py`, `_logging.py`, `preprocessing/` (novo `phone_number_extractor.py`). Removidos: `teleparser_extractors.py`, `schemas.py`, `teleparser_transformers.py`, `text_transformers.py`, `preprocessing/number_format.py`.
  - Scripts: `scripts/copy_cdr_to_local.sh`, `scripts/copy_from_databricks.sh`, `scripts/uploader.config.example.json`.
  - Testes: 18 arquivos `tests/test_*.py` novos, `tests/shell/copy_cdr_to_local.bats`, ativos binários e 17 notebooks em `tests/notebooks/`.
  - Documentação e configuração: `README.md`, `docs/teleutils_*.md`, exemplos, `.devcontainer/`, `.github/` (instruções e skills), `pyproject.toml`, `uv.lock`, `.gitignore`.
  - Componentes não modificados, mas afetados: `src/teleutils/robocalls/` (depende de API removida), `tests/tests.py`.
- **Alterações não commitadas ou não rastreadas:** apenas `docs/internal_relatorio_pre_pr.md` (relatório anterior, não rastreado, substituído por este).
- **Áreas não examinadas em profundidade:** a correção semântica de cada layout de CDR (posições e regras por fornecedor) foi avaliada por amostragem e pelos testes. A conferência integral contra CDRs reais é objeto dos documentos de linhagem. As skills Markdown em `.github/skills/` não foram auditadas em detalhe porque não afetam o pacote.
- **Limitações:** sem mypy no ambiente; sem execução de testes que exigem Databricks (`TELEUTILS_TEST_DATABRICKS_VOLUME`) ou runtime Iceberg (`ICEBERG_TESTS`/`ICEBERG_TEST_JARS`); sem consulta externa de vulnerabilidades; sem CI no GitHub (não há `.github/workflows/`; o `.gitlab-ci.yml` apenas sincroniza repositórios).

## 3. Verificações realizadas

| Verificação | Comando ou método | Situação | Resultado / observação |
| :-- | :-- | :-- | :-- |
| Escopo e histórico | `git merge-base origin/main dev`, `git diff --name-status/--stat origin/main...dev`, `git log --oneline` | Executado e aprovado | 118 arquivos, 368 commits; 8 commits marcados como breaking (`!:`). |
| Testes Python | `pytest -p no:cacheprovider --basetemp=<tmp> tests` (Python 3.9.25, Spark local) | Executado e reprovado | 645 aprovados, **1 falha** (`test_trino_loader.py::test_missing_required_column_fails_before_writing[nu_referencia]`), 10 ignorados por falta de infraestrutura. Ver TST-01. |
| Testes Bash | `bats tests/shell/copy_cdr_to_local.bats` (com `TMPDIR` temporário) | Executado e aprovado | 14/14. |
| Ruff — hooks do projeto (`I` e formatação) | `ruff check --select I` e `ruff format --check` nos `.py` rastreados | Executado e aprovado | 48 arquivos formatados; imports ordenados. Os hooks não incluem notebooks (`types_or: [python, pyi]`). |
| Ruff — regras padrão | `ruff check --no-cache src tests` | Executado e reprovado | 103 ocorrências, quase todas em notebooks e no pacote `robocalls`, que é anterior ao PR. No código do PR: 2 F401 em `_extractors_utils.py` (PR-02) e 2 ISC004 em `tests/test_etl_report.py`. |
| Compatibilidade Python 3.9 | Importação de todos os módulos e busca de sintaxe PEP 604/`match` sem `from __future__` | Executado e reprovado | Sintaxe compatível. `import teleutils.robocalls` falha com `ImportError` (COR-01). |
| `__all__` dos pacotes | Script de introspecção | Executado e aprovado | Todos os nomes exportados existem. |
| Dependências | `uv lock --check --offline`; comparação dos imports com `pyproject.toml` | Executado e aprovado | Lock consistente; imports de terceiros em `src`: `pandas`, `pyspark` (declarados). |
| Vulnerabilidades de dependências | — | Não executado | Exige consulta externa (sem autorização). |
| mypy (hook configurado) | — | Não executado | Ferramenta não instalada no `.venv`; o hook exige `pre-commit`, que pode instalar e reescrever arquivos. |
| ShellCheck e sintaxe | `bash -n scripts/*.sh`; `shellcheck -S warning scripts/*.sh` | Executado e aprovado | Sem avisos ou erros. |
| Segredos | Busca por padrões de credenciais nas linhas adicionadas do diff | Executado e aprovado | Nenhuma credencial encontrada. |
| Links da documentação | Script de verificação de links relativos e âncoras em `README.md` e `docs/` | Executado e reprovado | Arquivo inexistente `teleutils_scrips.md` (DOC-01); âncoras de linha defasadas (DOC-02). |
| Imports dos exemplos | Parser AST sobre blocos Python do README, `docs/teleutils_api.md` e notebooks | Executado e reprovado | README, API e exemplos válidos; 2 notebooks de `tests/notebooks/` usam APIs removidas (PR-02). |
| Notebooks versionados | Contagem de saídas e de valores semelhantes a telefones | Executado e aprovado | Nenhum notebook com saídas. |
| Hooks `pre-commit` e CI remota | — | Não executado | Podem instalar ambientes e reescrever arquivos; não há workflow de CI no GitHub. |
| Estado do repositório | `git status --porcelain=v1 --untracked-files=all` e `--ignored`, antes e depois | Executado e aprovado | Saídas idênticas. A única entrada é `?? docs/internal_relatorio_pre_pr.md`, preexistente e substituída por este relatório. Caches e temporários foram redirecionados para `mktemp -d` e removidos. |

## 4. Achados técnicos

### TST-01 — Teste do loader falha por usar o nome de coluna antigo `nu_referencia`

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Testes |
| Localização | `tests/test_trino_loader.py` — `test_missing_required_column_fails_before_writing` — linha 68; `tests/test_trino_loader_integration.py` — linhas 73, 81, 93, 142 |
| Confiança | Alta |
| Origem | Introduzido pelas alterações (renomeação em `35b8602`) |

- **Evidência:** `pytest` → `Failed: DID NOT RAISE <class 'ValueError'>` para `column='nu_referencia'`. `TARGET_SCHEMA` mapeia `"referencia": ("co_referencia", ...)` em `src/teleutils/_config.py:122`; `git grep nu_referencia` só encontra testes.
- **Problema:** o caso remove do Parquet simulado uma coluna que não existe mais no contrato. Por isso, `TrinoLoader.upsert_iceberg` não encontra coluna ausente e não levanta erro. O teste de integração (ignorado aqui) monta dados e espera erros com o mesmo nome antigo.
- **Impacto:** a suíte fica vermelha e a validação de uma coluna de chave do contrato atual (`co_referencia`) não é exercitada. Quem executar a integração Iceberg terá falhas espúrias.
- **Cenário:** qualquer execução de `pytest tests`.
- **Recomendação:** trocar `nu_referencia` por `co_referencia` nos dois arquivos.
- **Validação:** `pytest tests/test_trino_loader.py` com 0 falhas. Se houver runtime Iceberg, executar também `ICEBERG_TESTS=1 pytest tests/test_trino_loader_integration.py`.

### COR-01 — `teleutils.robocalls` deixou de ser importável

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Correção |
| Localização | `src/teleutils/robocalls/transformers.py:43`; `src/teleutils/__init__.py` (docstring); `docs/deprecated_robocalls.md:5,581` |
| Confiança | Alta |
| Origem | Introduzido pelas alterações (remoção de `preprocessing/number_format.py` e da reexportação de `normalize_number`) |

- **Evidência:** `import teleutils.robocalls` → `ImportError: cannot import name 'normalize_number' from 'teleutils.preprocessing'`.
- **Problema:** o pacote está "depreciado" em `README.md` e `docs/teleutils_api.md`, mas continua no wheel e é apresentado como subpacote principal na docstring de `teleutils/__init__.py`. O documento `docs/deprecated_robocalls.md` ainda descreve a dependência de `teleutils.preprocessing.number_format`. Na prática, o pacote não está removido nem funcional.
- **Impacto:** usuários de `v0.2.0` que importem `teleutils.robocalls` recebem erro de importação sem mensagem de descontinuação.
- **Cenário:** atualização do pacote por consumidor do pipeline de chamadas abusivas.
- **Recomendação:** decidir explicitamente entre remover o subpacote e a documentação associada ou levantar um erro de descontinuação explicativo na importação. Atualizar a docstring de `teleutils/__init__.py` em qualquer caso.
- **Validação:** `python -c "import teleutils.robocalls"` deve funcionar ou falhar com mensagem de descontinuação clara. A docstring e os documentos devem ser coerentes com a escolha.

### PR-01 — Quebras da API pública em relação a `v0.2.0` sem registro de migração

| Campo | Valor |
| :-- | :-- |
| Severidade | Médio |
| Categoria | Prontidão do PR |
| Localização | `src/teleutils/core/extractors/__init__.py`, `src/teleutils/core/transformers/__init__.py`, `src/teleutils/preprocessing/__init__.py`, `pyproject.toml:3` |
| Confiança | Alta |
| Origem | Introduzido pelas alterações |

- **Evidência:** em `origin/main` (tag `v0.2.0`), `__all__` exportava `CDRTeleparserExtractor`, `CDRTeleparserTransformer`, `CDRTextTransformer`, `normalize_number`, `normalize_number_pair`, `spark_normalize_number`, `validar_cnpj` e `spark_validar_cnpj`. Em `dev`, esses nomes não existem; foram substituídos por `CDRParquetExtractor`, `CDRTransformer`, `extract_number` e `is_valid_cnpj`. Há 8 commits `!:`, mas não há `CHANGELOG` nem seção de migração no README ou na API.
- **Problema:** as quebras são intencionais, mas não estão consolidadas em um lugar que o consumidor do pacote consulte. A versão permanece `0.2.0`. O histórico indica que o projeto incrementa a versão em `main` após o merge (`0b43962 Bump version to 0.2.0`), então isso é um lembrete, não um defeito.
- **Impacto:** código cliente de `v0.2.0` quebra na atualização sem orientação de equivalência entre as APIs antiga e nova.
- **Cenário:** publicação da próxima versão após o merge.
- **Recomendação:** listar as quebras e os substitutos na descrição do PR ou em uma nota de versão e planejar a versão seguinte como `0.3.0`, coerente com mudanças incompatíveis em `0.x`.
- **Validação:** descrição do PR ou nota de versão com a tabela de nomes removidos e seus substitutos.

### COR-02 — `output_file_prefix` ausente é aceito como `"<semana>_None"` no modo semanal

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Correção |
| Localização | `src/teleutils/core/orchestrators/etl.py` — `run_etl` — linhas 733–743 |
| Confiança | Alta |
| Origem | Introduzido pelas alterações (`e119b3e`) |

- **Evidência:** `item_config["output_file_prefix"] = f"{week_dir.lower()}_{output_file_prefix}"` é aplicado mesmo quando `raw_config.get("output_file_prefix")` é `None` ou não é string. Com `_prepare_config`, o valor `"semana86_None"` foi aceito e gerou `/Volumes/c/s/v/e/semana86_None_extracted.parquet`.
- **Problema:** a validação de presença e tipo de `output_file_prefix` em `config.py` é anulada pela composição prévia do valor.
- **Impacto:** a configuração incompleta não é rejeitada como `validation_error` e grava saídas com nome inesperado. Dois itens sem prefixo colidem e são barrados pela detecção de conflito, sem perda de dados.
- **Cenário:** `run_etl(..., base_folder=..., week_dir=...)` com item sem `output_file_prefix` ou com prefixo não string.
- **Recomendação:** compor o prefixo apenas quando `output_file_prefix` for `str`, como já ocorre com `source_folder`.
- **Validação:** teste em `tests/test_etl.py` com `base_folder`/`week_dir` e item sem prefixo, esperando `validation_error` na etapa `configuration`.

### COR-03 — `CDRTransformer.transform()` não encontra nenhum layout

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Correção |
| Localização | `src/teleutils/core/transformers/transformers.py` — `CDRTransformer.transform` — linhas 491–536 |
| Confiança | Alta |
| Origem | Introduzido pelas alterações (`373f9ca`) |

- **Evidência:** `transformer = globals().get(f"transform_{cdr_schema}")`; os transformadores são métodos da classe, não funções do módulo. A limitação é declarada na própria docstring e em `docs/teleutils_api.md:438–441`.
- **Problema:** um método público da API sempre levanta `ValueError` para os layouts do catálogo. Mesmo com despacho corrigido, `output_format` seria repassado a métodos que não o aceitam, exceto `transform_smp_ericsson_gsm`.
- **Impacto:** limitado, porque o orquestrador resolve os métodos com `getattr`. Ainda assim, a API expõe um despachante inutilizável.
- **Cenário:** chamada direta `transformer.transform(src, dst, "stfc_huawei_ngn")`.
- **Recomendação:** resolver com `getattr(self, f"transform_{cdr_schema}")` e repassar `output_format` só quando aplicável, ou remover o método.
- **Validação:** teste que chame `transform` com um schema do catálogo e confirme a delegação ao método do layout.

### DOC-01 — Links para `teleutils_scrips.md` (arquivo inexistente)

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Documentação |
| Localização | `docs/teleutils_api.md` — linhas 31, 1399, 1400 |
| Confiança | Alta |
| Origem | Introduzido pelas alterações |

- **Evidência:** `[referência dos scripts Bash](teleutils_scrips.md)`; o arquivo existente é `docs/teleutils_scripts.md`.
- **Impacto:** três links quebrados para a referência dos scripts.
- **Recomendação:** corrigir para `teleutils_scripts.md` e conferir as âncoras `#cópia-semanal-de-cdrs` e `#cópia-do-databricks`.
- **Validação:** reexecutar a verificação de links relativos sem ocorrências.

### DOC-02 — Âncoras de linha defasadas na documentação de linhagem

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Documentação |
| Localização | `docs/teleutils_linhagem_transformacoes_dados.md` — links `../src/...#L<n>` |
| Confiança | Alta |
| Origem | Introduzido pelas alterações (código reescrito em `b980b3b`, após a última atualização do documento em `cafe8dc`) |

- **Evidência (amostra):** `_write_parquet` → `#L698`, mas está na linha 717. `run_etl` → `#L628` (real: 639). `transform_stfc_sigma_claro` → `#L2040` (real: 2057). `TARGET_SCHEMA` → `_config.py#L118` (real: 120).
- **Impacto:** a navegação leva a linhas próximas, mas erradas, de um documento que se apresenta como referência fiel do código.
- **Recomendação:** recalcular as âncoras ou usar links para os arquivos sem número de linha.
- **Validação:** amostra de links abrindo a definição do símbolo citado.

### PR-02 — Resíduos de desenvolvimento e ativos não referenciados

| Campo | Valor |
| :-- | :-- |
| Severidade | Baixo |
| Categoria | Prontidão do PR |
| Localização | `src/teleutils/core/extractors/_extractors_utils.py:30–31`; `tests/debug_preprocessing.py`; `tests/test_example.py`; `tests/notebooks/normalizar_numeros.ipynb`; `tests/notebooks/normalizar_numeros_revisao.ipynb`; `tests/assets/easi/**/*.zip` |
| Confiança | Alta |
| Origem | Introduzido pelas alterações; `tests/test_example.py` e `tests/tests.py` são anteriores ao PR |

- **Evidência:** Ruff F401 para `functools.wraps` e `typing.cast`, que sobraram após a remoção do decorador em `b24c8bc`. `tests/debug_preprocessing.py` é um script com `print`. Os dois notebooks importam `normalize_number`/`teleutils.preprocessing.number_format`, que foram removidos. Os cinco `.zip` de `tests/assets/easi/` (~2,6 MB) não são referenciados por nenhum arquivo rastreado.
- **Impacto:** ruído de manutenção, notebooks que falham ao executar e binários permanentes no histórico do Git.
- **Recomendação:** remover os imports não usados, atualizar ou remover os notebooks obsoletos, mover o script de depuração para fora de `tests/` ou removê-lo e confirmar a necessidade dos `.zip` antes do merge.
- **Validação:** `ruff check src` sem F401; os notebooks executam ou não existem mais; `git grep assets/easi` justifica os ativos mantidos.

### SEC-01 — Hipótese: ativos de teste podem conter números de assinantes reais

| Campo | Valor |
| :-- | :-- |
| Severidade | Informativo |
| Categoria | Segurança |
| Localização | `tests/assets/sample_numbers.parquet` (700 linhas), `tests/assets/number_format_revision.xlsx` (500), `tests/assets/number_format_validation.xlsx` (100), `tests/debug_preprocessing.py` (16 valores) |
| Confiança | Baixa |
| Origem | Introduzido pelas alterações (`9a598e8` e seguintes) |

- **Evidência:** arquivos com colunas `numero_original`/`source_number` e valores em formatos de CDR (com prefixo de prestadora e preenchimento `F`). Não há documento que declare se os dados são sintéticos ou anonimizados. Os valores não foram reproduzidos neste relatório.
- **O que verificar:** confirmar a procedência dos números. Se vierem de CDRs reais, avaliar o enquadramento como dado pessoal (LGPD) e substituir por amostras sintéticas ou mascaradas antes de publicar o repositório. Também seria necessário considerar o histórico do Git.

## 5. Riscos residuais

- Testes de integração com Databricks (6) e Iceberg/H2 (5) não foram executados. O teste Iceberg contém o mesmo nome antigo de TST-01 e falharia se executado.
- A correção semântica de cada layout de fornecedor depende de CDRs reais, que não foram usados. Os testes cobrem contratos, configuração, orquestração, sessões Spark e relatórios, mas não comparam saídas reais por layout.
- `CDRBaseTransformer.__init__` mantém, por decisão documentada, o processamento quando não consegue fixar `TIMESTAMP_NTZ` (por exemplo, em sessões sem `newSession()`), apenas com aviso. Nesse cenário, os tipos de timestamp dependem da sessão do chamador.
- `TrinoLoader.upsert_iceberg` executa `DELETE` e `INSERT` em commits separados, sem rollback, conforme documentado. Escritas concorrentes no mesmo destino precisam ser serializadas pelo operador.
- mypy, vulnerabilidades de dependências e CI remota não foram verificados.

## 6. Recomendações

- **A. Obrigatórias antes do PR:** corrigir o nome da coluna nos testes do loader (TST-01) e reexecutar `pytest tests` sem falhas.
- **B. Recomendáveis antes do PR:** definir o destino de `teleutils.robocalls` (COR-01); registrar as quebras de API e a versão seguinte na descrição do PR (PR-01); corrigir a composição de `output_file_prefix` (COR-02); corrigir os links (DOC-01); limpar os resíduos (PR-02); confirmar a procedência dos números de teste (SEC-01).
- **C. Melhorias futuras, não bloqueantes:** corrigir ou remover `CDRTransformer.transform` (COR-03); recalcular as âncoras de linha (DOC-02); adicionar CI que execute `pytest`, `bats` e Ruff em Python 3.9; instalar mypy no grupo `dev` para que o hook seja reproduzível.

## 7. Checklist de prontidão

| Item | Situação | Base (achado ou verificação) |
| :-- | :-- | :-- |
| Correção funcional verificada | APROVADO (com ressalvas) | 645 testes aprovados, 14 Bats aprovados; COR-01, COR-02 e COR-03 não bloqueantes. |
| Testes relevantes aprovados | REPROVADO | TST-01. |
| Segurança avaliada | APROVADO (com ressalva) | Sem segredos, sem injeção SQL com entrada externa no loader (identificadores delimitados) e ShellCheck limpo; SEC-01 é uma hipótese. |
| Dependências verificadas | APROVADO | `uv lock --check --offline` e imports declarados; vulnerabilidades NÃO VERIFICADAS. |
| Documentação consistente | REPROVADO | DOC-01, DOC-02 e COR-01 (docstring e documento do pacote depreciado). |
| Interfaces públicas verificadas | APROVADO (com ressalva) | `__all__` íntegro; quebras intencionais sem nota de migração (PR-01). |
| Compatibilidade avaliada | APROVADO | Python 3.9.25; sintaxe compatível; quebras de API em PR-01. |
| CI/CD verificado | NÃO VERIFICADO | Não há workflow de testes; hooks não executados por possível reescrita de arquivos. |
| Ausência de arquivos indevidos | APROVADO (com ressalva) | Notebooks sem saídas; PR-02 (resíduos e binários não referenciados). |
| Ausência de problemas bloqueantes | REPROVADO | TST-01 torna essencial o item de testes reprovado. |

## 8. Parecer final

**NOT READY**

O critério de ordem 1 se aplica: o item essencial "testes relevantes aprovados" está `REPROVADO`. A suíte local falha por TST-01, causado pela renomeação `nu_referencia` → `co_referencia` feita no próprio PR. A inspeção do diff não encontrou achados críticos ou altos. Ruff (hooks), ShellCheck, Bats, lock de dependências, varredura de segredos e 645 testes Spark locais passaram. Depois de corrigir TST-01 e com `pytest tests` aprovado, o parecer esperado é **READY WITH RESERVATIONS**, por causa de COR-01, PR-01 e dos achados baixos.
