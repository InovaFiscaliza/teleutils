# Procedimento de Publicação do Teleutils

## 1. Objetivo

Este documento descreve o procedimento para publicar novas versões
do pacote Python `teleutils`, incluindo:

1. Preparação da versão.
2. Integração das alterações à branch `main`.
3. Construção e validação das distribuições.
4. Publicação no TestPyPI.
5. Validação da instalação pelo TestPyPI.
6. Criação da tag Git.
7. Criação da GitHub Release.
8. Publicação manual no PyPI oficial.
9. Validação da versão publicada.
10. Sincronização das branches `main` e `dev`.

O processo utiliza GitHub Actions e Trusted Publishing (OIDC),
dispensando tokens permanentes de autenticação.

## 2. Repositórios e ambientes

### Código-fonte

https://github.com/InovaFiscaliza/teleutils

### GitHub Releases

https://github.com/InovaFiscaliza/teleutils/releases

### GitHub Actions

https://github.com/InovaFiscaliza/teleutils/actions

### TestPyPI

https://test.pypi.org/project/teleutils/

### PyPI oficial

https://pypi.org/project/teleutils/

### Branches

- `dev`: desenvolvimento e correção de problemas.
- `main`: código estável utilizado nas publicações.

### Workflows

- `.github/workflows/publish-test.yml`
- `.github/workflows/publish.yml`

### Ambientes GitHub

- `testpypi`
- `pypi`

Os dois ambientes utilizam Trusted Publishing.

O workflow de produção deve permanecer configurado para execução
manual, evitando publicações acidentais ao criar tags ou Releases.

---

# 3. Preparação da versão

## 3.1. Atualizar a branch de desenvolvimento

```bash
git switch dev
git fetch origin
git pull --ff-only origin dev
```

Verificar o estado do repositório:

```bash
git status
```

Não deve haver alterações locais pendentes.

## 3.2. Atualizar o número da versão

Exemplo para a versão 0.3.2:

```bash
uv version 0.3.2
```

Confirmar:

```bash
uv version
```

Resultado esperado:

```text
teleutils 0.3.2
```

Verificar as alterações:

```bash
git diff
```

O arquivo `pyproject.toml` deve apresentar a versão correta.

Verificar também se `uv.lock` foi atualizado.

## 3.3. Atualizar a documentação

Antes de publicar:

- Atualizar `CHANGELOG.md`.
- Revisar `README.md`, quando necessário.
- Documentar novas funcionalidades.
- Documentar correções relevantes.
- Registrar alterações incompatíveis, quando existirem.
- Atualizar exemplos afetados pelas mudanças.

## 3.4. Executar os testes

Executar a suíte Python:

```bash
uv run pytest -q tests \
    --ignore=tests/notebooks \
    --ignore=tests/test_databricks_integration.py
```

Executar os testes Bash:

```bash
bats tests/shell/copy_cdr_to_local.bats \
     tests/shell/copy_from_databricks.bats
```

Executar as verificações de qualidade configuradas no projeto.

Em alterações relacionadas ao Databricks, realizar também
testes funcionais no ambiente autorizado, quando aplicável.

## 3.5. Registrar as alterações

```bash
git add pyproject.toml uv.lock CHANGELOG.md
```

Adicionar também os demais arquivos modificados que deverão
integrar a versão.

```bash
git commit -m "chore: prepare release 0.3.2"
```

Enviar ao GitHub:

```bash
git push origin dev
```

---

# 4. Integrar as alterações à main

No GitHub:

1. Acessar o repositório `InovaFiscaliza/teleutils`.
2. Selecionar `Pull requests`.
3. Clicar em `New pull request`.
4. Configurar:
   - Base: `main`.
   - Compare: `dev`.
5. Revisar as alterações.
6. Preencher o título e a descrição do PR.
7. Confirmar os testes e verificações disponíveis.
8. Obter as aprovações necessárias.
9. Realizar o merge.

Após o merge, atualizar a branch local:

```bash
git switch main
git pull --ff-only origin main
```

Confirmar:

```bash
uv version
git status
```

A versão deve corresponder à versão que será publicada.

O repositório deve estar limpo.

---

# 5. Construir e validar as distribuições

Na branch `main`, executar:

```bash
uv build --no-sources
```

Os arquivos esperados para a versão 0.3.2 são:

```text
dist/teleutils-0.3.2-py3-none-any.whl
dist/teleutils-0.3.2.tar.gz
```

Listar os arquivos:

```bash
ls -lh dist/
```

Verificar o conteúdo do Wheel:

```bash
unzip -l dist/teleutils-0.3.2-py3-none-any.whl
```

Verificar o conteúdo do pacote de código-fonte:

```bash
tar -tzf dist/teleutils-0.3.2.tar.gz
```

Confirmar que:

- Os módulos Python necessários estão presentes.
- Não existem credenciais ou arquivos sensíveis.
- Não existem checkpoints do Jupyter.
- Não existem arquivos temporários indevidos.
- Os metadados correspondem à versão correta.

O arquivo `pyproject.toml.orig` na distribuição de código-fonte
é um comportamento esperado do backend `uv_build`.

## 5.1. Validar os metadados

```bash
uvx twine check dist/teleutils-0.3.2-*
```

Resultado esperado:

```text
PASSED
```

Não prosseguir se houver erros de validação.

---

# 6. Publicação de teste no TestPyPI

O TestPyPI permite verificar o processo de distribuição antes
da publicação oficial.

## 6.1. Verificar o workflow

Arquivo:

```text
.github/workflows/publish-test.yml
```

O workflow deve:

1. Construir as distribuições.
2. Validar os metadados.
3. Enviar os artefatos entre os jobs.
4. Autenticar por OIDC.
5. Publicar no TestPyPI.

A URL de publicação deve ser:

```text
https://test.pypi.org/legacy/
```

O ambiente utilizado deve ser:

```text
testpypi
```

O Trusted Publisher no TestPyPI deve corresponder ao
repositório, workflow e ambiente configurados no GitHub.

## 6.2. Executar o workflow

Acessar:

https://github.com/InovaFiscaliza/teleutils/actions

1. Selecionar `Publish to TestPyPI`.
2. Clicar em `Run workflow`.
3. Selecionar a referência apropriada.

Se o workflow de teste continuar com execução manual
sem restrição por tag, selecionar `main`, já atualizada
com a versão que será testada.

4. Clicar em `Run workflow`.
5. Acompanhar a execução.

Os jobs esperados são:

- `Build distributions`.
- `Publish to TestPyPI`.

Ambos devem terminar com sucesso.

## 6.3. Confirmar a publicação

Acessar:

https://test.pypi.org/project/teleutils/

Confirmar:

- Versão publicada.
- Arquivos Wheel e sdist.
- Metadados.
- Descrição do pacote.

IMPORTANTE:

O TestPyPI não permite substituir arquivos de distribuição
que já foram publicados.

Se a mesma versão já tiver sido publicada, não tentar
reenviar os mesmos arquivos.

Utilizar uma nova versão de teste, quando necessário.

---

# 7. Validar a instalação pelo TestPyPI

Criar um ambiente virtual isolado:

```bash
uv venv /tmp/teleutils-testpypi --python 3.9
```

Instalar a versão publicada:

```bash
uv pip install \
    --python /tmp/teleutils-testpypi/bin/python \
    --index https://pypi.org/simple \
    --extra-index-url https://test.pypi.org/simple \
    --index-strategy unsafe-best-match \
    "teleutils==0.3.2"
```

ATENÇÃO:

A opção `unsafe-best-match` permite consultar versões de ambos
os índices e reduz a proteção contra ataques de dependency confusion.

Utilizar somente neste teste controlado.

Não adotar essa opção como configuração permanente de produção.

## 7.1. Verificar a instalação

Executar fora do diretório do projeto:

```bash
cd /tmp
```

Depois:

```bash
/tmp/teleutils-testpypi/bin/python -c \
'import teleutils; from importlib.metadata import version; print(version("teleutils")); print(teleutils.__file__)'
```

Resultado esperado:

```text
0.3.2
```

O caminho do módulo deve apontar para `site-packages`.

Se a instalação ou a importação falhar, investigar antes
de continuar com a publicação oficial.

---

# 8. Criar a tag Git

Após validar a versão no TestPyPI, retornar à raiz
do repositório.

Atualizar a `main`:

```bash
git switch main
git pull --ff-only origin main
```

Confirmar a versão:

```bash
uv version
```

Verificar se a tag já existe:

```bash
git tag -l "v0.3.2"
git ls-remote --tags origin "refs/tags/v0.3.2"
```

Se a tag não existir, criar:

```bash
git tag -a v0.3.2 -m "Release teleutils 0.3.2"
```

Verificar:

```bash
git show --no-patch v0.3.2
```

Enviar ao GitHub:

```bash
git push origin v0.3.2
```

IMPORTANTE:

O envio da tag não deve publicar automaticamente o pacote
no PyPI oficial.

O workflow de produção deve utilizar exclusivamente
`workflow_dispatch`.

---

# 9. Criar a GitHub Release

Acessar:

https://github.com/InovaFiscaliza/teleutils/releases

1. Clicar em `Draft a new release`.
2. Selecionar a tag `v0.3.2`.
3. Informar o título:

```text
teleutils v0.3.2
```

4. Preencher as notas da versão.

As notas devem incluir:

- Resumo das alterações.
- Funcionalidades adicionadas.
- Problemas corrigidos.
- Breaking Changes, quando existentes.
- Testes e validações realizados.
- Limitações conhecidas.
- Orientações de migração, quando necessárias.

5. Marcar `Set as the latest release`.
6. Não marcar `Set as a pre-release` para uma versão estável.
7. Clicar em `Publish release`.

Confirmar que a Release aparece na página pública do GitHub.

A publicação da GitHub Release não deve iniciar automaticamente
a publicação no PyPI.

---

# 10. Publicar manualmente no PyPI oficial

## 10.1. Verificar o workflow

Arquivo:

```text
.github/workflows/publish.yml
```

O gatilho deve ser:

```yaml
# A publicação no PyPI exige acionamento manual.
on:
  workflow_dispatch:
```

O job de construção deve possuir a proteção:

```yaml
if: startsWith(github.ref, 'refs/tags/v')
```

Essa condição impede a construção quando o usuário seleciona
uma branch em vez de uma tag de versão.

O workflow também deve verificar se a versão da tag corresponde
à versão declarada no pacote.

O ambiente de publicação deve ser:

```text
pypi
```

A autenticação deve utilizar Trusted Publishing (OIDC).

## 10.2. Executar a publicação

Acessar:

https://github.com/InovaFiscaliza/teleutils/actions

1. Selecionar `Publish to PyPI`.
2. Clicar em `Run workflow`.
3. No campo `Use workflow from`, selecionar:

```text
v0.3.2
```

4. Confirmar que foi selecionada uma tag, e não `main`.
5. Clicar em `Run workflow`.

Acompanhar os jobs:

- `Build distributions`.
- `Publish to PyPI`.

Se o ambiente `pypi` exigir aprovação, autorizá-la
após conferir a versão e a referência selecionadas.

## 10.3. Confirmar o resultado

A publicação será considerada concluída quando:

- O job de construção terminar com sucesso.
- O job de publicação terminar com sucesso.
- A versão estiver disponível no PyPI oficial.

Acessar:

https://pypi.org/project/teleutils/

Confirmar a presença da versão 0.3.2.

---

# 11. Validar a instalação pelo PyPI oficial

Criar um ambiente virtual:

```bash
uv venv /tmp/teleutils-pypi --python 3.9
```

Instalar:

```bash
uv pip install \
    --python /tmp/teleutils-pypi/bin/python \
    "teleutils==0.3.2"
```

Executar fora da raiz do repositório:

```bash
cd /tmp
```

Verificar:

```bash
/tmp/teleutils-pypi/bin/python -c \
'import teleutils; from importlib.metadata import version; print(version("teleutils")); print(teleutils.__file__)'
```

Resultado esperado:

```text
0.3.2
```

O módulo deve ser carregado de `site-packages`.

Quando aplicável, realizar também um teste funcional com
as APIs públicas mais importantes do pacote.

---

# 12. Sincronizar main e dev

Depois da publicação, atualizar as referências locais:

```bash
git fetch origin
```

Atualizar a `main`:

```bash
git switch main
git pull --ff-only origin main
```

Atualizar a `dev`:

```bash
git switch dev
git pull --ff-only origin dev
```

Incorporar eventuais alterações da `main`:

```bash
git merge main
```

Se não houver alterações pendentes, o Git poderá informar:

```text
Already up to date.
```

Enviar a `dev` atualizada:

```bash
git push origin dev
```

Confirmar:

```bash
git branch -vv
git status
```

---

# 13. Cuidados importantes

## 13.1. Não reutilizar versões publicadas

O PyPI não permite substituir arquivos já publicados.

Mesmo após excluir uma versão, os nomes dos arquivos utilizados
não podem ser reutilizados.

Se for necessário corrigir uma publicação, criar uma nova versão.

Exemplo:

```text
0.3.2 -> 0.3.3
```

## 13.2. Não mover tags de versões publicadas

Uma tag de Release deve continuar apontando para o commit
correspondente à versão publicada.

Não reutilizar a mesma tag para outro commit.

## 13.3. Não publicar diretamente da main

A publicação oficial deve utilizar uma tag de versão.

Exemplo:

```text
v0.3.2
```

Isso permite identificar exatamente o código utilizado
na construção do pacote.

## 13.4. Não automatizar a publicação oficial

A publicação no PyPI deve permanecer manual.

Criar uma tag ou uma GitHub Release não deve publicar
automaticamente o pacote.

## 13.5. Preservar o Trusted Publishing

Não armazenar tokens permanentes de publicação no repositório.

Manter a autenticação por OIDC e as permissões restritas
ao job responsável pela publicação.

---

# 14. Checklist final

## Preparação

- [ ] Versão atualizada no pyproject.toml.
- [ ] uv.lock revisado.
- [ ] CHANGELOG.md atualizado.
- [ ] Testes relevantes aprovados.
- [ ] Alterações integradas à main.

## Distribuição

- [ ] Wheel gerado.
- [ ] sdist gerado.
- [ ] Conteúdo das distribuições revisado.
- [ ] Twine check aprovado.

## TestPyPI

- [ ] Workflow de teste executado.
- [ ] Publicação concluída.
- [ ] Instalação pelo TestPyPI validada.
- [ ] Importação do pacote confirmada.

## GitHub Release

- [ ] Tag criada.
- [ ] Tag enviada ao GitHub.
- [ ] Release criada.
- [ ] Notas da versão preenchidas.
- [ ] Release publicada.

## PyPI oficial

- [ ] Tag correta selecionada manualmente.
- [ ] Workflow executado.
- [ ] Build aprovado.
- [ ] Publicação aprovada.
- [ ] Versão disponível no PyPI.
- [ ] Instalação pelo PyPI validada.

## Encerramento

- [ ] Branch main atualizada.
- [ ] Branch dev sincronizada.
- [ ] Repositório local limpo.
- [ ] Versão e documentação consistentes.

---

# 15. Resumo do fluxo

O fluxo recomendado é:

1. Desenvolver e testar na `dev`.
2. Atualizar a versão.
3. Criar PR para `main`.
4. Realizar o merge.
5. Construir e validar as distribuições.
6. Publicar no TestPyPI.
7. Testar a instalação pelo TestPyPI.
8. Criar a tag da versão.
9. Criar a GitHub Release.
10. Publicar manualmente no PyPI selecionando a tag.
11. Validar a instalação oficial.
12. Sincronizar `main` e `dev`.

Esse procedimento deve ser repetido a cada nova versão do teleutils.

# Apêndice A — Sincronização da branch dev com a main

## A.1. Objetivo

Este procedimento descreve como incorporar à branch `dev` todas as
alterações presentes na branch `main`.

A operação é recomendada após a integração de Pull Requests,
publicação de novas versões ou realização de correções diretamente
na `main`.

O objetivo é garantir que a `dev` contenha as atualizações mais
recentes da `main`, preservando eventuais commits exclusivos da
branch de desenvolvimento.

**Direção da sincronização:**

`main → dev`

## A.2. Verificar o estado do repositório

Na raiz do projeto `teleutils`, execute:

```bash
git status
```

Confirme que não existem alterações locais pendentes.

Caso existam, registre-as em um commit ou armazene-as temporariamente
antes de prosseguir.

## A.3. Atualizar as referências remotas

```bash
git fetch origin
```

Esse comando atualiza as referências remotas, incluindo:

- `origin/main`
- `origin/dev`

Não modifica os arquivos do diretório de trabalho.

## A.4. Atualizar a branch dev local

Selecione a branch de desenvolvimento:

```bash
git switch dev
```

Atualize-a com os commits disponíveis no GitHub:

```bash
git pull --ff-only origin dev
```

A opção `--ff-only` permite atualizar a branch somente quando
não for necessário criar um commit de merge.

Se houver divergência entre a branch local e a remota,
o comando será interrompido para evitar uma integração automática.

## A.5. Incorporar as alterações da main

Com a branch `dev` selecionada, execute:

```bash
git merge origin/main
```

Esse comando incorpora à `dev` os commits da `main` que ainda
não fazem parte de seu histórico.

### Possíveis resultados

**Caso 1 — Já está atualizada**

```text
Already up to date.
```

Significa que a `dev` já contém todos os commits da `main`.

Nenhuma alteração adicional é necessária.

**Caso 2 — Fast-forward**

O Git avança a referência da `dev` até o commit mais recente
da `main`, sem criar um novo commit de merge.

**Caso 3 — Merge automático**

Se as branches tiverem históricos divergentes, mas as alterações
forem compatíveis, o Git poderá criar um commit de merge.

**Caso 4 — Conflitos**

Se houver alterações incompatíveis, o Git interromperá o merge.

Identifique os arquivos afetados:

```bash
git status
```

Resolva os conflitos nos arquivos indicados.

Depois, registre os arquivos resolvidos:

```bash
git add CAMINHO_DO_ARQUIVO
```

Conclua o merge:

```bash
git merge --continue
```

Caso seja necessário cancelar um merge ainda não concluído:

```bash
git merge --abort
```

Não utilize `git reset --hard` para resolver conflitos sem avaliar
o impacto sobre as alterações locais.

## A.6. Publicar a dev atualizada

Após concluir o merge:

```bash
git push origin dev
```

Isso atualiza a branch `dev` no GitHub.

## A.7. Verificar a sincronização

Execute:

```bash
git status
```

O resultado esperado é um diretório de trabalho limpo.

Verifique as branches:

```bash
git branch -vv
```

Para identificar commits da `main` que ainda não estejam na `dev`:

```bash
git log dev..origin/main --oneline
```

**Resultado esperado:** nenhuma saída.

Isso confirma que todos os commits de `origin/main` estão
presentes no histórico da `dev`.

Para verificar commits exclusivos da `dev`:

```bash
git log origin/main..dev --oneline
```

Esse comando poderá apresentar resultados caso existam
desenvolvimentos ainda não integrados à `main`.

## A.8. Sequência resumida

Quando o repositório estiver limpo e não houver conflitos,
o procedimento completo será:

```bash
# Verifica alterações locais.
git status

# Atualiza as referências remotas.
git fetch origin

# Seleciona a branch de desenvolvimento.
git switch dev

# Atualiza a dev local.
git pull --ff-only origin dev

# Incorpora as alterações da main.
git merge origin/main

# Publica a dev atualizada.
git push origin dev

# Confirma o estado final.
git status
git branch -vv

# Verifica se há commits da main ausentes na dev.
git log dev..origin/main --oneline
```

## A.9. Cuidados importantes

1. **Executar o merge na direção correta.**

   A branch selecionada deve ser `dev`, pois ela receberá
   as alterações da `main`.

2. **Não utilizar `git reset --hard origin/main`.**

   Esse comando pode descartar commits e alterações locais
   que ainda não tenham sido integrados à `main`.

3. **Não utilizar `git push --force`.**

   A sincronização normal não exige reescrever o histórico remoto.

4. **Resolver conflitos antes do push.**

   Nunca considere a sincronização concluída enquanto houver
   conflitos de merge pendentes.

5. **Preservar as tags de versões publicadas.**

   A sincronização entre branches não exige modificar ou recriar
   tags de versões anteriores.

6. **Verificar a direção da operação.**

   O comando `git merge origin/main`, executado na `dev`,
   incorpora as alterações da `main` à `dev`.

## A.10. Checklist

- [ ] Diretório de trabalho verificado.
- [ ] Referências remotas atualizadas.
- [ ] Branch `dev` selecionada.
- [ ] Branch `dev` local atualizada.
- [ ] Merge de `origin/main` realizado.
- [ ] Conflitos resolvidos, quando existentes.
- [ ] Branch `dev` enviada ao GitHub.
- [ ] Ausência de commits da `main` pendentes na `dev` confirmada.
- [ ] Diretório de trabalho limpo.

**Resultado esperado:** a branch `dev` contém todas as alterações
da `main` e permanece preparada para novos desenvolvimentos.
