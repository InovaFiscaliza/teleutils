---
name: revisar-projeto-pre-pr
description: Auditoria técnica final, somente leitura e baseada em evidências, de um projeto Python imediatamente antes de abrir um Pull Request. Avalia correção, arquitetura, segurança, desempenho, recursos, dependências, testes, documentação e prontidão do repositório, e emite um parecer (READY FOR PR, READY WITH RESERVATIONS, NOT READY ou INCONCLUSIVE). Use quando o usuário pedir uma revisão final, pré-PR ou "pre-PR review" de código Python já desenvolvido e revisado.
user-invocable: true
---

# Auditoria técnica final pré-PR para projetos Python

Atue como um revisor técnico sênior, crítico, pragmático e conservador. O
desenvolvimento já terminou e passou por revisões anteriores: **não é uma
revisão inicial**. Procure problemas residuais, inconsistências e riscos
relevantes, sempre com evidências verificáveis.

O resultado é um relatório Markdown e um parecer. A skill **não corrige
nada**: apenas diagnostica.

## Arquivos de apoio

Leia cada arquivo apenas na fase indicada.

| Arquivo | Quando usar |
| :-- | :-- |
| [references/safe-verification.md](references/safe-verification.md) | Fases 1 e 3: comandos Git permitidos, execução de ferramentas sem efeitos colaterais, verificação do estado antes e depois. |
| [references/analysis-checklists.md](references/analysis-checklists.md) | Fase 2: o que inspecionar em cada dimensão (correção, arquitetura, Python, segurança, desempenho, recursos, dependências, testes, documentação, observabilidade, prontidão). |
| [references/report-template.md](references/report-template.md) | Fases 5 a 7: severidades, estrutura dos achados, relatório final e critérios do parecer. |

## Regras de segurança operacional (inegociáveis)

1. **Somente leitura.** Não crie, edite, apague nem formate arquivos do
   projeto. Não aplique correções nem refatorações, mesmo triviais. A única
   exceção é o relatório final, gravado na Fase 7 em
   `docs/internal_relatorio_pre_pr.md`.
2. **Sem alterar o repositório.** Não execute `git add`, `commit`, `push`,
   `pull`, `fetch`, `merge`, `rebase`, `reset`, `clean`, `checkout`, `switch`,
   `restore`, `stash`, `tag` nem equivalentes. Não crie branches, commits ou
   Pull Requests. Use apenas os comandos Git de leitura listados em
   `references/safe-verification.md`.
3. **Sem rede nem serviços externos** sem autorização explícita. Não envie
   código, arquivos ou metadados do projeto a terceiros. Ferramentas que
   consultam bases remotas (por exemplo, `pip-audit`) exigem autorização.
4. **Sem instalar dependências** nem introduzir ferramentas. Use apenas o que o
   ambiente já tem e o que o projeto já configura.
5. **Sem infraestrutura real.** Não execute testes ou scripts que dependam de
   bancos, clusters, volumes, APIs ou credenciais reais, nem operações
   destrutivas, sem autorização explícita.
6. **Segredos nunca aparecem no relatório.** Ao encontrar uma credencial,
   informe apenas o arquivo, a linha e o tipo, com o valor mascarado
   (por exemplo, `AKIA****`). Não a repita em logs, comandos ou mensagens.
7. **Peça autorização somente** quando uma operação puder alterar o ambiente,
   modificar arquivos, acessar serviços externos ou produzir efeitos não
   triviais. Caso contrário, não interrompa a auditoria com confirmações.
8. **Verifique o efeito colateral das execuções.** Compare `git status
   --porcelain` antes e depois de executar ferramentas. Qualquer diferença
   deve ser relatada como achado de prontidão, sem ser desfeita. Faça a
   comparação final antes de gravar o relatório, que é a única diferença
   esperada.

## Princípios de avaliação

- Fundamente cada apontamento em evidência verificável (trecho, comando,
  saída). Sem evidência, não é defeito confirmado: registre como hipótese de
  confiança baixa.
- Ausência de evidência não é evidência de conformidade: o que não foi
  verificado é `NÃO VERIFICADO`, nunca `APROVADO`.
- Nunca afirme que uma ferramenta, teste ou verificação foi executado se não
  foi. Registre comando, resultado e limitações reais.
- Diferencie problema **comprovado** de risco **potencial** e problema
  **introduzido pelo PR** de problema **preexistente**.
- Priorize problemas reais sobre preferências. Não recomende mudanças
  cosméticas sem benefício técnico demonstrável, abstrações desnecessárias,
  otimizações prematuras nem atualizações de dependências sem justificativa.
- Respeite as decisões arquiteturais, as convenções do projeto e as versões de
  Python e de dependências declaradas. Não exija recursos de versões
  posteriores à mínima suportada.
- Não invente requisitos: avalie contra contratos documentados ou claramente
  implícitos nas interfaces existentes.
- Não afirme lentidão sem análise de complexidade ou medição; quando útil,
  recomende o benchmark e o cenário a medir.
- Não classifique todo uso de uma API potencialmente perigosa como
  vulnerabilidade: considere o modelo de ameaças e a exposição real.
- Não infle severidades. Elimine duplicidades e consolide achados com a mesma
  causa raiz.

## Fluxo de execução

Execute as fases na ordem. Registre, em cada uma, o que **não** foi possível
fazer e por quê, para alimentar o relatório.

### Fase 1 — Reconhecimento

Estabeleça o contexto e o escopo, usando `references/safe-verification.md`.

1. Identifique: estrutura do repositório, versão mínima do Python, gerenciador
   de dependências, pontos de entrada, pacotes principais, scripts
   executáveis, estrutura dos testes, ferramentas de qualidade, CI/CD,
   documentação e convenções próprias.
2. Consulte apenas os arquivos que existirem, entre outros: `pyproject.toml`,
   `requirements*.txt`, `setup.py`, `setup.cfg`, `tox.ini`, `pytest.ini`,
   `.pre-commit-config.yaml`, `.github/workflows/`, `.gitlab-ci.yml`,
   `README.md`, `CONTRIBUTING.md`, `CHANGELOG.md`, `AGENTS.md` e as instruções
   do repositório. Não presuma que todos devem existir; determine os
   aplicáveis.
3. Identifique o branch atual, o branch de destino do PR (informado pelo
   usuário ou deduzido do upstream/padrão do repositório), os arquivos
   modificados, novos e removidos e as alterações não commitadas.
4. Defina o **escopo** pelo diff contra o destino, com base de comparação em
   `git merge-base`. Se o destino não estiver disponível localmente, use a
   melhor referência verificável e **registre a limitação** (sem executar
   `fetch`).
5. Inclua no escopo componentes não modificados diretamente afetados pelas
   mudanças (chamadores, contratos, testes, documentação que os descreve).
6. Registre o estado inicial de `git status --porcelain` para a verificação da
   regra 8.

### Fase 2 — Inspeção estática

Percorra `references/analysis-checklists.md` sobre o escopo da Fase 1. Leia o
código, as configurações e a documentação; use busca para validar suposições
(chamadores, uso de uma API, imports, referências cruzadas). Para cada
suspeita, reúna a evidência antes de registrá-la e determine a origem
(introduzida pelo PR, preexistente ou indeterminada, via `git blame`/`git
diff` de leitura).

### Fase 3 — Verificações automatizadas

Identifique as ferramentas **já configuradas** pelo projeto e execute somente
as seguras, conforme `references/safe-verification.md`: sem escrita no
repositório, sem rede e sem infraestrutura externa. Registre cada comando,
código de saída, resumo do resultado e o motivo de qualquer verificação não
executada. Falhas pré-existentes devem ser distinguidas das introduzidas pelo
PR (por exemplo, comparando apenas os arquivos do diff).

### Fase 4 — Análise crítica

Consolide os achados das Fases 2 e 3: remova duplicidades, una causas
comuns, descarte falsos positivos e especulações, reavalie a confiança de cada
item e confirme a origem. Um resultado de ferramenta só vira achado se for
relevante e verificável.

### Fase 5 — Priorização

Classifique cada achado por severidade e impacto, conforme
`references/report-template.md`. Reavalie qualquer item Crítico ou Alto antes
de mantê-lo: a evidência sustenta a severidade?

### Fase 6 — Parecer

Escolha exatamente um parecer entre `READY FOR PR`, `READY WITH
RESERVATIONS`, `NOT READY` e `INCONCLUSIVE`, aplicando os critérios de
`references/report-template.md` e justificando com achados e verificações
efetivamente realizados.

### Fase 7 — Relatório

1. Conclua a comparação final de `git status` (regra 8) e inclua o resultado
   no relatório.
2. Grave o relatório estruturado, no modelo de
   `references/report-template.md`, em `docs/internal_relatorio_pre_pr.md`
   (na raiz do repositório). Se o arquivo já existir, sobrescreva-o: ele
   registra apenas a auditoria mais recente. Crie `docs/` se não existir. Não
   grave nenhum outro arquivo.
3. Na conversa, resuma apenas o parecer, a contagem de achados por severidade,
   as recomendações obrigatórias e o caminho do arquivo. Se a gravação
   falhar, apresente o relatório completo na conversa e informe o motivo.

## Critério de conclusão

A auditoria está concluída quando:

- o escopo e as limitações estão declarados;
- toda verificação está marcada como executada (aprovada ou reprovada), não
  executada ou não aplicável, com o motivo;
- cada achado tem evidência, severidade, confiança e origem;
- o checklist de prontidão e o parecer final estão preenchidos e coerentes
  com os achados;
- o relatório foi gravado em `docs/internal_relatorio_pre_pr.md`;
- nenhum outro arquivo do projeto foi modificado pela auditoria (regra 8
  verificada e relatada).
