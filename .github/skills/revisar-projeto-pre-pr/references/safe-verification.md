# Verificação segura

Este arquivo define como coletar contexto e executar ferramentas sem alterar o
repositório. Em caso de dúvida sobre um efeito colateral, não execute e
registre `NÃO VERIFICADO` com o motivo.

## 1. Comandos Git de leitura permitidos

| Objetivo | Comando |
| :-- | :-- |
| Branch atual | `git branch --show-current` |
| Remotos e upstream | `git remote -v`; `git rev-parse --abbrev-ref @{upstream}` |
| Estado e arquivos não rastreados | `git status --porcelain=v1 --untracked-files=all` |
| Branches locais e remotos já conhecidos | `git branch -a --list` |
| Base de comparação | `git merge-base HEAD <destino>` |
| Arquivos alterados | `git diff --name-status <base>...HEAD`; `git diff --name-status` (não commitadas); `git diff --name-status --cached` (staged) |
| Diff de um arquivo | `git diff <base>...HEAD -- <arquivo>` |
| Resumo de alterações | `git diff --stat <base>...HEAD`; `git log --oneline <base>..HEAD` |
| Conteúdo no destino | `git show <destino>:<arquivo>` |
| Autoria de uma linha | `git blame -L <início>,<fim> -- <arquivo>` |
| Arquivos rastreados | `git ls-files` |
| Arquivo ignorado ou não | `git check-ignore -v <caminho>` |

Resolução do branch de destino, em ordem: informado pelo usuário; upstream do
branch atual; `origin/HEAD`; `main` ou `master` local. Se nenhum existir,
registre a limitação e compare com o commit anterior verificável.

**Nunca** use: `fetch`, `pull`, `add`, `commit`, `push`, `reset`, `clean`,
`checkout`, `switch`, `restore`, `stash`, `rebase`, `merge`, `tag`, `gc` nem
`config` com escrita. Se o destino remoto estiver desatualizado, informe isso;
não o atualize.

## 2. Garantia de não modificação

1. Antes da Fase 3, salve a saída de `git status --porcelain=v1
   --untracked-files=all` e, quando útil, a de `git status --porcelain
   --ignored` (para detectar caches e artefatos em caminhos ignorados).
2. Depois de cada conjunto de execuções, compare. Qualquer arquivo novo,
   alterado ou removido é um **achado de prontidão** (por exemplo, ferramenta
   que grava cache ou relatório no repositório). Não o remova: relate o
   caminho e o comando responsável.
3. Prefira executar com variáveis e opções que redirecionem as escritas para
   um diretório temporário fora do repositório (por exemplo, `mktemp -d`),
   removendo apenas o que a própria auditoria criou ali.

Variáveis úteis ao executar ferramentas Python:

| Variável | Efeito |
| :-- | :-- |
| `PYTHONDONTWRITEBYTECODE=1` | Evita criar `__pycache__`/`.pyc`. |
| `COVERAGE_FILE=<tmp>/.coverage` | Grava os dados de cobertura fora do repositório. |
| `MYPY_CACHE_DIR=<tmp>/mypy` | Desloca o cache do mypy. |
| `RUFF_CACHE_DIR=<tmp>/ruff` | Desloca o cache do Ruff. |
| `PYTEST_ADDOPTS="-p no:cacheprovider"` | Desabilita `.pytest_cache`. |

## 3. Descoberta das ferramentas do projeto

Use somente o que o projeto **já configura** ou que já está instalado no
ambiente selecionado. Procure a configuração (`[tool.*]` em `pyproject.toml`,
`tox.ini`, `setup.cfg`, `pytest.ini`, `.pre-commit-config.yaml`, workflows de
CI) e confira a disponibilidade com `command -v` ou `python -m <ferramenta>
--version`.

- Use o interpretador/ambiente do projeto (por exemplo, `.venv`) **apenas se
  já existir**. `uv run` e `poetry run` podem criar ou sincronizar ambientes:
  prefira o executável do ambiente já criado ou `uv run --no-sync` quando o
  ambiente existir.
- Se a ferramenta não está configurada nem instalada, registre
  `NÃO EXECUTADO: ferramenta indisponível`. Não a instale.
- Use os comandos do CI do projeto como referência do que "deve passar".

## 4. Ferramentas e invocações seguras

Os comandos abaixo são **exemplos**; adapte aos caminhos e à configuração do
projeto. Execute-os na raiz do repositório.

| Ferramenta | Invocação (somente verificação) | Observações |
| :-- | :-- | :-- |
| Ruff (lint) | `ruff check --no-cache .` | Nunca use `--fix`. |
| Ruff (formato) | `ruff format --check --no-cache .` | Nunca sem `--check`. |
| Black | `black --check --diff .` | Nunca sem `--check`. |
| isort | `isort --check-only --diff .` | Nunca sem `--check-only`. |
| mypy | `mypy --cache-dir=/dev/null .` | Respeita a configuração do projeto. |
| Pyright | `pyright` | Sem `--watch`. |
| Bandit | `bandit -q -r <pacotes> -f txt` | Não use `-o` dentro do repositório. Interprete os resultados pelo contexto. |
| pytest | `pytest -p no:cacheprovider --basetemp=<tmp>/pytest` | Antes, confirme que os testes não exigem infraestrutura real (seção 5). |
| Cobertura | `coverage run -m pytest ...` e `coverage report`, com `COVERAGE_FILE` temporário | Use a cobertura como indício, nunca como medida de qualidade. |
| ShellCheck / Bats | `shellcheck <script>`; `bats <arquivo>` | Somente para scripts do escopo, sem rede nem infraestrutura. |
| Sintaxe Python | `python -c "import ast,sys; ast.parse(open(sys.argv[1]).read())" <arquivo>` | Evite `compileall`, que grava `.pyc`. |
| Sintaxe Bash | `bash -n <script>` | Não executa o script. |
| Pendências residuais | Busca por `TODO`, `FIXME`, `XXX`, `breakpoint(`, `pdb` e `print(` nos arquivos do diff | Use a ferramenta de busca; não grave saída no repositório. |

Ferramentas que **exigem autorização explícita** antes de executar:

| Ferramenta | Motivo |
| :-- | :-- |
| `pip-audit`, `safety` e similares | Consultam bases remotas e enviam nomes e versões das dependências. Alternativa sem rede: ver a seção 6. |
| `pre-commit run` | Pode instalar ambientes de hooks, acessar a rede e **reescrever arquivos**. Alternativa: executar individualmente, em modo de verificação, as ferramentas que os hooks invocam. |
| `pip install`, `uv sync`, `poetry install` | Instalam dependências (proibido). |
| `tox`, `nox` | Criam ambientes e instalam dependências. |
| Suítes de integração, E2E ou que usem credenciais | Dependem de infraestrutura externa ou dados sensíveis. |

## 5. Triagem antes de executar testes

Antes de rodar a suíte:

1. Leia os marcadores (`integration`, `slow`, `e2e`), as `conftest.py`, os
   fixtures de sessão e as variáveis de ambiente exigidas.
2. Identifique testes que acessam rede, bancos, clusters, volumes, serviços de
   nuvem ou escrevem fora de diretórios temporários.
3. Execute apenas o subconjunto seguro (por exemplo, `-m "not integration"` ou
   arquivos específicos), registrando exatamente o que foi excluído e por quê.
   Se não for possível delimitar um subconjunto seguro, marque os testes como
   `NÃO VERIFICADO` e peça autorização.
4. Defina um timeout razoável. Se um teste travar ou estourar o tempo, relate o
   fato e o comando; não repita indefinidamente.
5. Teste falho: se viável sem alterar o repositório, verifique se a falha vem
   do PR (por exemplo, relendo o destino com `git show <destino>:<arquivo>`).
   Se não for viável, registre a origem como não determinada.

## 6. Análise de dependências sem rede

Sem autorização para consultar bases remotas:

- compare as dependências declaradas (`pyproject.toml`, `requirements*.txt`,
  locks) com os imports efetivos do código (ausentes, não utilizadas, apenas
  de desenvolvimento usadas em produção);
- verifique se o lock existe e é consistente com o manifesto (nomes e
  restrições; não o regenere);
- verifique restrições de versão compatíveis com o Python mínimo declarado;
- registre `NÃO VERIFICADO` para vulnerabilidades conhecidas, informando que
  essa verificação exige consulta externa.

## 7. Tratamento de segredos nas verificações

- Ao inspecionar `.env`, arquivos de configuração e saídas, **não imprima**
  valores sensíveis; reporte somente o caminho, a linha e o tipo, mascarando o
  valor.
- Considere o histórico apenas quando o escopo exigir (por exemplo, segredo em
  um commit do PR) e relate a ocorrência sem reproduzir o segredo.
- Se encontrar uma credencial possivelmente válida, recomende revogação e
  rotação no relatório, sem testá-la contra qualquer serviço.
