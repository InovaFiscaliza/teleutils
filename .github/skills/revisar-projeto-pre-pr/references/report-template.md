# Classificação, achados, relatório e parecer

## 1. Severidade

Classifique pelo **impacto demonstrado**, não pelo pior caso hipotético. Em
dúvida entre dois níveis, adote o menor e registre a incerteza em
**Confiança**.

| Severidade | Critério | Efeito no parecer |
| :-- | :-- | :-- |
| CRÍTICO | Vulnerabilidade grave explorável; perda ou corrupção de dados concreta; falha que inviabiliza funcionalidade essencial; outro risco grave **demonstrado**. | Bloqueante. |
| ALTO | Defeito funcional relevante; risco de segurança significativo; falha importante de confiabilidade; incompatibilidade relevante; problema que deve ser resolvido antes do PR. | Bloqueante. |
| MÉDIO | Manutenibilidade relevante; tratamento insuficiente de erros; lacuna importante de testes; inconsistência técnica com impacto demonstrável. | Ressalva (bloqueante só se a lacuna cobrir um caminho crítico novo). |
| BAIXO | Melhoria localizada; inconsistência menor; ajuste recomendável, não bloqueante. | Ressalva leve. |
| INFORMATIVO | Observação técnica; oportunidade futura; risco residual aceito ou não comprovado. | Nenhum. |

Regras:

- Hipóteses de **confiança baixa** nunca podem ser Críticas ou Altas; são
  apresentadas como "hipótese a verificar", com o que seria necessário para
  confirmá-las.
- Não classifique como Crítico sem evidência suficiente da exploração ou do
  dano.
- Um problema **preexistente** não bloqueia o PR, salvo se o PR o agravar ou
  depender dele. Registre a origem e trate-o como risco residual ou melhoria
  futura.
- Consolide achados com a mesma causa raiz em um único achado e liste todas as
  localizações.

## 2. Estrutura de cada achado

Use uma seção por achado, neste formato. Em achados Baixos ou Informativos,
mantenha os campos essenciais e seja breve.

```markdown
#### <ID> — <Título curto e objetivo>

| Campo | Valor |
| :-- | :-- |
| Severidade | Crítico / Alto / Médio / Baixo / Informativo |
| Categoria | Segurança, Correção, Arquitetura, Testes, Desempenho, Documentação, Dependências, Recursos, Observabilidade, Prontidão do PR |
| Localização | `caminho/arquivo.py` — função/classe — linhas |
| Confiança | Alta / Média / Baixa |
| Origem | Introduzido pelas alterações / Preexistente / Não determinada |

- **Evidência:** trecho curto, comando ou saída verificável (sem segredos).
- **Problema:** explicação técnica do defeito ou risco.
- **Impacto:** consequências concretas ou plausíveis.
- **Cenário:** condições necessárias para a manifestação.
- **Recomendação:** correção objetiva e proporcional.
- **Validação:** como verificar que foi resolvido (teste, comando, critério).
```

Convenção de IDs: prefixo por categoria e numeração sequencial no relatório
(`SEC-01`, `COR-01`, `ARQ-01`, `TST-01`, `DES-01`, `DOC-01`, `DEP-01`,
`REC-01`, `OBS-01`, `PR-01`).

Para hipóteses de confiança baixa, use o título "Hipótese: …" e substitua
**Recomendação** por **O que verificar**.

## 3. Estrutura do relatório

Grave o relatório em `docs/internal_relatorio_pre_pr.md`, em português do
Brasil, nesta ordem, sobrescrevendo a versão anterior. Use tabelas para dados
comparáveis e mantenha parágrafos curtos. O prefixo `internal_` indica que o
documento não é listado no README.

````markdown
# Relatório de auditoria pré-PR — <projeto>

## 1. Resumo executivo
Avaliação objetiva da qualidade e da prontidão em até 6 linhas: parecer,
principais achados bloqueantes (se houver) e principais limitações.

| Severidade | Quantidade |
| :-- | :-- |
| Crítico | n |
| Alto | n |
| Médio | n |
| Baixo | n |
| Informativo | n |

## 2. Escopo da auditoria
- **Branch analisado:** …
- **Referência de comparação:** branch/commit de destino e como foi obtida
  (`merge-base`); declare se o destino remoto pode estar desatualizado.
- **Arquivos e componentes avaliados:** contagem e lista resumida
  (adicionados / modificados / removidos), incluindo componentes não
  modificados diretamente afetados.
- **Alterações não commitadas ou não rastreadas consideradas:** …
- **Áreas não examinadas:** … e o motivo.
- **Limitações encontradas:** …

## 3. Verificações realizadas
| Verificação | Comando | Situação | Resultado / observação |
| :-- | :-- | :-- | :-- |
| … | `…` | Executado e aprovado / Executado e reprovado / Não executado / Não aplicável | … |

Inclua também o resultado da comparação de `git status` antes e depois
(nenhum arquivo modificado pela auditoria além do próprio relatório, ou a
lista de diferenças) e o motivo de cada verificação não executada.

## 4. Achados técnicos
Ordenados por severidade (Crítico → Informativo) e, dentro dela, por
prioridade. Um bloco por achado (formato da seção 2). Se não houver achados,
declare isso e cite as verificações que sustentam a conclusão.

## 5. Riscos residuais
Riscos conhecidos que permanecem após a revisão: preexistentes, hipóteses não
verificadas, áreas não examinadas e verificações impossíveis no ambiente.

## 6. Recomendações
- **A. Obrigatórias antes do PR:** achados bloqueantes e pré-requisitos.
- **B. Recomendáveis antes do PR:** …
- **C. Melhorias futuras, não bloqueantes:** …
Referencie os IDs dos achados.

## 7. Checklist de prontidão
| Item | Situação | Base (achado ou verificação) |
| :-- | :-- | :-- |
| Correção funcional verificada | APROVADO / REPROVADO / NÃO VERIFICADO / NÃO APLICÁVEL | … |
| Testes relevantes aprovados | … | … |
| Segurança avaliada | … | … |
| Dependências verificadas | … | … |
| Documentação consistente | … | … |
| Interfaces públicas verificadas | … | … |
| Compatibilidade avaliada | … | … |
| CI/CD verificado | … | … |
| Ausência de arquivos indevidos | … | … |
| Ausência de problemas bloqueantes | … | … |

## 8. Parecer final
**<READY FOR PR | READY WITH RESERVATIONS | NOT READY | INCONCLUSIVE>**

Justificativa baseada nos achados e nas verificações efetivamente realizadas.
````

## 4. Critérios do parecer

Use **exatamente uma** das classificações abaixo e aplique a primeira regra
que se verificar, na ordem apresentada.

| Ordem | Parecer | Critério |
| :-- | :-- | :-- |
| 1 | `NOT READY` | Há ao menos um achado **Crítico ou Alto** com confiança Alta ou Média, introduzido ou agravado pelo PR; ou o checklist tem item essencial `REPROVADO` (testes relevantes falhando por causa do PR, segredo versionado, quebra de interface pública sem tratamento). |
| 2 | `INCONCLUSIVE` | Não é possível emitir parecer fundamentado: escopo ou destino de comparação indeterminável; verificações essenciais impossíveis de executar ou ler; ou áreas centrais do PR não examinadas. Nenhum `NOT READY` comprovado. |
| 3 | `READY WITH RESERVATIONS` | Nenhum bloqueante, mas há achados Médios ou Baixos relevantes, verificações não essenciais `NÃO VERIFICADO` com limitação justificada, ou riscos residuais explícitos. |
| 4 | `READY FOR PR` | Nenhum achado bloqueante, evidências suficientes nas verificações essenciais e apenas achados Informativos ou Baixos pontuais. |

Observações:

- "Verificações essenciais" são: reconhecimento do escopo, inspeção estática do
  diff, execução dos testes relacionados (quando existirem e forem seguros),
  segurança do código alterado e estado do repositório.
- `NÃO VERIFICADO` em itens essenciais impede `READY FOR PR`.
- Um achado Alto de origem preexistente, não agravado pelo PR, não
  desencadeia `NOT READY`; registre-o em Riscos residuais.
- Justifique o parecer citando IDs de achados e verificações; não use
  linguagem vaga como "parece estar bom".

## 5. Tom e formato

- Seja direto e técnico; evite elogios genéricos e adjetivos sem evidência.
- Não repita o mesmo achado em seções diferentes: referencie pelo ID.
- Nomes de arquivos, funções, classes, comandos e identificadores em `código`.
- Nunca inclua segredos, mesmo parcialmente reconhecíveis; mascare.
- Declare o que **não** foi feito com a mesma clareza do que foi feito.
