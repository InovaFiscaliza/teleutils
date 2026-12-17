# Relatório de reauditoria incremental pré-MR

## 1. Resumo executivo

COR-01 foi corrigido e os cenários inválidos da CLI agora falham com relatório `FAILED`; `[]` continua válido. COR-02 foi tratado pela restrição de domínio documentada, com risco residual aceito. TST-01 foi corrigido e os testes Bats passaram. Foi identificado um novo defeito Alto: o commit `606f4ce` removeu a permissão executável de `scripts/copy_from_databricks.sh`, e a invocação documentada falha com código 126. O parecer é **NOT READY FOR MR** até a interface documentada voltar a funcionar.

| Severidade de novos achados | Quantidade |
| :-- | --: |
| Crítico | 0 |
| Alto | 1 |
| Médio | 0 |
| Baixo | 0 |
| Informativo | 0 |

## 2. Escopo

- **Commit de referência:** `e2d3296`.
- **HEAD auditado:** `606f4cec0a938dfb9cdc3e258e67ba287a7c05a7` (`dev`).
- **Commits examinados:** `f8755de` (atualização do relatório prévio), `0a4157f` (primeira correção de listagem vazia), `4805c18` (documentação da restrição de nomes) e `606f4ce` (validação JSON e simulador).
- **Arquivos alterados desde a referência:** `docs/internal_relatorio_pre_pr.md`, `docs/teleutils_scripts.md`, `scripts/copy_from_databricks.sh` e `tests/shell/fake_databricks.sh`. Não houve alteração nos arquivos `.bats`; eles foram usados para validar os comportamentos existentes.
- **Alterações funcionais/documentais:** validação da resposta JSON em `list_rows()`; propagação de erros no simulador; documentação da resposta JSON e da restrição de nomes; atualização do relatório da auditoria anterior. A alteração de modo do script para `100644` foi introduzida em `606f4ce` e não é necessária para as correções funcionais.
- **Limites:** nenhuma conexão com Databricks ou serviço externo foi feita. A validação da CLI foi simulada localmente. Nenhum teste Python foi executado porque as mudanças auditadas não alteram o pacote Python. A admissibilidade de nomes com tabulação ou quebra de linha no Unity Catalog não foi verificada nem é necessária para aceitar a restrição de domínio fornecida.
- O estado Git estava limpo antes dos testes e permaneceu limpo após as verificações, antes da criação deste relatório. A comparação após a criação está registrada na seção 3.

## 3. Verificações realizadas

| Verificação | Comando ou método | Resultado | Observações |
| :-- | :-- | :-- | :-- |
| Estado e identificação do diff | `git status --short`; `git log --oneline e2d3296..HEAD`; `git diff --stat e2d3296 HEAD`; `git diff --name-status e2d3296 HEAD` | Executado | Estado inicial limpo; quatro commits e quatro caminhos modificados identificados. |
| Inspeção das alterações | `git diff e2d3296 HEAD --` nos quatro caminhos em escopo; leitura das funções relacionadas e do relatório anterior | Executado | A alteração de permissão executável foi localizada no commit `606f4ce`; demais alterações correspondem aos três achados anteriores e à atualização do relatório. |
| Sintaxe e lint Bash | `bash -n scripts/copy_from_databricks.sh`; `bash -n tests/shell/fake_databricks.sh`; `shellcheck -x scripts/copy_from_databricks.sh tests/shell/fake_databricks.sh` | Aprovado | Os três comandos terminaram com código 0. |
| Bats — cópia Databricks | `bats tests/shell/copy_from_databricks.bats` | Aprovado | 16 testes passaram. |
| Bats — cópia semanal | `bats tests/shell/copy_cdr_to_local.bats` | Aprovado | 26 testes passaram. Não há alteração nesse script; a suíte foi executada conforme solicitado. |
| Matriz COR-01 | Harness local temporário: CLI simulada via `FAKE_JSON` e `FAKE_CLI_STATUS`, invocando `bash scripts/copy_from_databricks.sh --from /remote --to <destino-temporário>` | Aprovado | Foram exercitados os cenários A–L descritos na seção 4. Nenhuma escrita foi feita no repositório. |
| Falhas do simulador | Invocações locais de `fake_databricks.sh` com origem ausente, destino inválido e `jq` simulado retornando 23; listagem e cópia válidas em diretório temporário | Aprovado | Erros operacionais retornaram códigos não zero; falha do `jq` preservou código 23. |
| Mecanismos `FAKE_*` | Busca nos testes Bats e execução da suíte Databricks | Aprovado | `FAKE_DROP`, `FAKE_TRUNC`, `FAKE_RACE`, `FAKE_FILE_RACE`, `FAKE_FAIL` e `FAKE_LS_JSON` continuam cobertos e funcionais nos cenários existentes. |
| Restrição COR-02 e documentação | Inspeção de `docs/teleutils_scripts.md`, comentários em `copy_from_databricks.sh` e testes com nomes do domínio suportado | Aprovado com risco aceito | Restrição sobre tabulações e quebras de linha está explícita; não há promessa de suporte irrestrito. Os testes de nomes convencionais e barra invertida passaram. |
| Opções da CLI | `bash scripts/copy_from_databricks.sh --help` comparado com a tabela e o exemplo da documentação | Aprovado quanto às opções | `--from`, `--to`, `--help` e `-h` correspondem. A chamada direta do exemplo foi reprovada separadamente por falta de permissão de execução. |
| Invocação executável documentada | `./scripts/copy_from_databricks.sh --help` | Reprovado | Retornou código 126 e `Permission denied`; o modo no HEAD é `100644`, ante `100755` em `e2d3296`. Ver COR-03. |
| Testes Python e serviços reais | Não executados | Não aplicável / restrição de escopo | Não houve alteração Python. Databricks e serviços externos foram excluídos pelas regras da auditoria. |
| Estado final do repositório | `git status --porcelain=v1 --untracked-files=all`, antes da gravação do relatório | Sem alterações antes do relatório | Depois de gravar, a única diferença esperada é o novo arquivo `internal_relatorio_reauditoria_pre_pr.md`; nenhum outro arquivo foi alterado pela auditoria. |

### Resultado da matriz COR-01

| Cenário | Resultado observado |
| :-- | :-- |
| A. `[]` | Código 0, `failures: 0`, status `SUCCESS`; origem vazia aceita. |
| B. Array válido com entradas | Código 0 e `SUCCESS`; coberto pelo harness com entrada válida e pelos testes Bats que copiam itens Parquet válidos. |
| C. Saída vazia | Código 1, `failures: 1`, status `FAILED`; nenhum aviso de origem sem Parquet e nenhum processamento de itens. |
| D. Apenas espaços | Código 1, `failures: 1`, status `FAILED`; rejeitada como resposta vazia. |
| E. Apenas quebras de linha | Código 1, `failures: 1`, status `FAILED`; rejeitada como resposta vazia. |
| F. Objeto em vez de array | Código 1, `failures: 1`, status `FAILED`; JSON incompatível. |
| G. `null` | Código 1, `failures: 1`, status `FAILED`; JSON incompatível. |
| H. Documento incompleto | Código 1, `failures: 1`, status `FAILED`; erro de parsing/validação. |
| I. Dois arrays consecutivos | Código 1, `failures: 1`, status `FAILED`; quantidade de documentos rejeitada. |
| J. Array com objeto estruturalmente inválido | Código 1, `failures: 1`, status `FAILED`; entrada rejeitada. |
| K. CLI retorna código 17 | Código 1, `failures: 1`, status `FAILED`; a falha da CLI não é convertida em sucesso, embora o script exponha seu código operacional genérico 1. |
| L. CLI retorna zero sem JSON | Mesmo resultado de C: código 1, `failures: 1`, status `FAILED`. |

Nos casos inválidos, `list_source()` propaga a falha e `main()` encerra antes do laço de cópia; não há classificação indevida como listagem vazia válida. Para resposta vazia ou JSON inválido, o log contém o erro da validação e o erro de listagem; a CLI com status não zero resulta no erro de listagem. Os contadores e o relatório final foram observados no harness em todos os casos.

## 4. Situação dos achados anteriores

| Achado | Situação | Evidência | Observações |
| :-- | :-- | :-- | :-- |
| COR-01 | CORRIGIDO | `list_rows()` em `scripts/copy_from_databricks.sh:260-296` rejeita saída vazia/branca, usa `jq -s` para exigir um documento e array, valida cada entrada; `list_source()` e `main()` propagam a falha. Matriz A–L e 16 Bats Databricks aprovados. | `[]` continua válido. CLI com status diferente de zero não chega ao caminho de sucesso. |
| COR-02 | TRATADO — RISCO RESIDUAL ACEITO | `docs/teleutils_scripts.md` declara explicitamente a não suportabilidade de tabulações e quebras de linha, inclusive finais; comentários em `copy_from_databricks.sh` registram a mesma premissa e o efeito da substituição de comando. | Nomes fora do domínio não são validados explicitamente, conforme documentado e aceito pelo requisito. Não foi demonstrado defeito para nomes suportados. |
| TST-01 | CORRIGIDO | `tests/shell/fake_databricks.sh` ativa `set -o pipefail` e encerra após falha do `cp`. Testes locais confirmaram falhas de `find`, `jq` e `cp` com status não zero; duas suítes Bats passaram. | Injeções de falha existentes também permaneceram cobertas. |

## 5. Novos achados

#### COR-03 — Permissão executável removida do script de cópia

| Campo | Valor |
| :-- | :-- |
| Severidade | Alto |
| Categoria | Correção / Compatibilidade |
| Localização | `scripts/copy_from_databricks.sh` — modo do arquivo; chamada documentada em `docs/teleutils_scripts.md:123` |
| Confiança | Alta |
| Origem | Introduzido pelas alterações, commit `606f4ce` |

- **Evidência:** `git ls-tree e2d3296 scripts/copy_from_databricks.sh` registra modo `100755`; no HEAD registra `100644`. A execução `./scripts/copy_from_databricks.sh --help` retornou 126 com `Permission denied`. A documentação orienta a execução direta com `./scripts/copy_from_databricks.sh`.
- **Problema:** a remoção do bit executável torna inválida a forma de uso documentada e impede iniciar o script diretamente.
- **Impacto:** usuários que seguem o exemplo da documentação não conseguem iniciar a cópia; a execução via `bash scripts/copy_from_databricks.sh` funciona, mas não é o comando documentado.
- **Cenário:** checkout do HEAD e execução direta do comando documentado.
- **Recomendação:** restaurar o modo executável e verificar que `./scripts/copy_from_databricks.sh --help` e o comando de cópia documentado iniciem normalmente.
- **Validação:** a execução direta de `--help` deve retornar código 0; `git ls-tree HEAD scripts/copy_from_databricks.sh` deve indicar `100755`.

## 6. Riscos residuais

- A implementação não oferece suporte a nomes de arquivo ou diretório com tabulações ou quebras de linha, conforme restrição expressa do projeto; essa limitação não foi reclassificada como defeito.
- O contrato da CLI real do Databricks não foi exercitado. Os cenários de stdout vazio, JSON inválido e status não zero foram reproduzidos com um simulador local.
- A auditoria é incremental: não reexecutou a suíte Python nem repetiu a auditoria integral do projeto.
- Nenhuma afirmação sobre permissões de nomes no Unity Catalog foi verificada independentemente.

## 7. Checklist de prontidão para MR

| Item | Situação | Base |
| :-- | :-- | :-- |
| Correções funcionais anteriores | APROVADO | COR-01 e TST-01 corrigidos; COR-02 tratado com risco residual aceito. |
| Testes automatizados relevantes | APROVADO com ressalva | 42 Bats passaram; os testes chamam o script via `bash` e não detectaram COR-03. |
| Ausência de regressões no escopo | REPROVADO | COR-03 impede a chamada direta documentada. |
| Documentação | REPROVADO parcialmente | Validação JSON, `[]`, restrição de nomes e opções estão corretos; o exemplo de execução direta falha devido a COR-03. |
| Compatibilidade da interface CLI | REPROVADO | Forma de invocação documentada retorna 126. |
| Segurança no escopo auditado | APROVADO no recorte estático | Nenhum novo problema de segurança identificado nas alterações inspecionadas; sem execução contra serviço real ou auditoria ampla. |
| Estado do repositório | APROVADO | Limpo antes e após as verificações; apenas o relatório solicitado é criado pela auditoria. |
| Ausência de problemas bloqueantes | REPROVADO | COR-03, severidade Alta, deve ser resolvido antes do MR. |

## 8. Parecer final

**NOT READY FOR MR**

COR-01 e TST-01 foram corrigidos conforme a matriz de testes, e COR-02 está adequadamente tratado como risco residual aceito. Contudo, a alteração de modo introduzida em `606f4ce` quebra o comando de entrada documentado: a chamada direta foi reproduzida com código 126. Restaurar a permissão executável e validar a invocação documentada é necessário antes da abertura do Merge Request.
