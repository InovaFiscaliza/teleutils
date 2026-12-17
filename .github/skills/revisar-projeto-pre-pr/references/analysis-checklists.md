# Checklists de inspeção estática

Use estes itens como **roteiro de busca**, não como lista de verificação
mecânica: aplique apenas o que o código do escopo torna relevante. Cada item
só vira achado quando houver evidência, impacto plausível e relevância para o
contexto do projeto (finalidade, volume de dados, exposição, usuários).

Ordem sugerida: seções 1 a 3 sobre o diff; depois 4 a 10, conforme o que o
diff tocar; a seção 11 ao final, cruzando com o que foi encontrado.

## 1. Correção funcional

- Erros lógicos e de condição de contorno: limites (`<` vs `<=`), listas ou
  entradas vazias, `None`, strings vazias, zero, valores negativos, tipos
  inesperados, off-by-one, ordenação e estabilidade.
- Entradas inválidas ou externas sem validação onde o contrato exige.
- Exceções: não tratadas onde deveriam ser; capturadas em excesso
  (`except Exception`, `except:` sem relançar ou registrar); `pass` silencioso;
  perda do contexto (`raise` sem `from`); `assert` usado como validação de
  entrada.
- Fluxos incompletos: ramos não tratados, retornos implícitos de `None`,
  laços que podem não terminar.
- Concorrência: condições de corrida, estado global compartilhado,
  `threading`/`asyncio`/`multiprocessing` sem sincronização, `await` ausente,
  chamadas bloqueantes em código assíncrono.
- Não determinismo: dependência de ordem de `set`/`dict` em saídas
  persistidas, horário, aleatoriedade sem semente, locale, fuso horário.
- Mutabilidade: argumentos padrão mutáveis, mutação de parâmetros recebidos,
  cópias rasas indevidas, estado de classe compartilhado, cache sem
  invalidação.
- Efeitos colaterais inesperados em importação (execução no nível do módulo),
  em propriedades ou em funções com nomes que sugerem leitura.
- Consistência entre interface e implementação: assinatura, retorno,
  exceções e valores padrão versus docstrings, type hints, testes e
  documentação.
- Conformidade com requisitos e contratos **documentados ou claramente
  implícitos**; não crie requisitos novos.

## 2. Arquitetura e design

- Separação de responsabilidades e coesão: módulos/funções que misturam E/S,
  regra de negócio e apresentação sem necessidade.
- Acoplamento: dependências cruzadas entre camadas, conhecimento excessivo de
  detalhes internos de outros módulos, imports circulares.
- Encapsulamento e organização de pacotes (`__init__.py`, `__all__`, itens
  privados com `_` usados externamente).
- Duplicação **relevante** de lógica (que já divergiu ou provavelmente
  divergirá), não semelhança superficial.
- Clareza das interfaces, testabilidade (dependências injetáveis, ausência de
  globais difíceis de isolar) e extensibilidade proporcional ao uso real.
- Complexidade desnecessária: abstrações sem segundo uso, hierarquias
  profundas, configuração em excesso. Prefira a solução simples e correta.
- Consistência com as decisões arquiteturais e convenções existentes; desvios
  só são achados se causarem dano demonstrável.
- Princípios (SOLID, DRY, KISS, YAGNI, Separation of Concerns): use como
  lente, nunca como regra mecânica.

## 3. Qualidade e idiomas Python

- Convenções aplicáveis (PEP 8, 257, 484, 526, 585, 604, 621): relevantes só
  quando afetam leitura, manutenção, ferramentas do projeto ou a versão mínima
  suportada. Verifique **a versão mínima antes** de apontar sintaxe ou tipos
  (por exemplo, `X | Y` e `list[int]` exigem versões que podem não ser
  suportadas).
- Nomes claros e consistentes; type hints coerentes (retornos, `Optional`,
  genéricos, `Any` excessivo), sem divergência entre hints e comportamento.
- Uso adequado de dataclasses, enums, `pathlib`, context managers,
  comprehensions, geradores e `logging` (em vez de `print` em bibliotecas).
- Imports e variáveis não utilizados, código inacessível, obsoleto ou
  comentado, `TODO`/`FIXME` pendentes, `print`/`breakpoint` residuais.
- Complexidade ciclomática, funções muito longas e múltiplas
  responsabilidades: relevantes quando prejudicam a verificação ou a
  manutenção.
- Uso inadequado da linguagem: `is` com literais, `==` com `None`,
  `eval`/`exec`, `global`, `type()` em vez de `isinstance`, `import *`,
  sobrescrita de builtins.

## 4. Segurança

Considere o modelo de ameaças e a superfície real (CLI local, biblioteca,
serviço exposto, pipeline interno). Classifique como **vulnerabilidade
confirmada** apenas quando o caminho de exploração estiver demonstrado no
código; caso contrário, é risco condicional.

- Segredos: credenciais, tokens, chaves, senhas e URLs com credenciais no
  código, nas configurações, nos notebooks, nos testes e nos exemplos.
- `subprocess`/`os.system`: `shell=True`, comando montado por concatenação
  com entrada externa, `PATH` não controlado.
- Caminhos: path traversal, entrada externa em caminhos, `..`, links
  simbólicos, `extractall` de arquivos compactados sem validação.
- Desserialização e execução dinâmica: `pickle`, `marshal`, `yaml.load` sem
  `SafeLoader`, `eval`, `exec`, `compile`, `__import__` com entrada externa.
- Injeção: SQL montado por formatação, templates, expressões de
  DataFrame/SQL construídas com entrada externa.
- Arquivos temporários: `tempfile.mktemp`, nomes previsíveis em `/tmp`,
  permissões excessivas (`chmod 777`), limpeza ausente.
- Logs e erros: segredos, dados pessoais ou sensíveis em logs, mensagens de
  erro e relatórios.
- Rede e criptografia: verificação TLS desabilitada, hashes fracos para
  segurança, aleatoriedade não criptográfica para tokens.
- Validação insuficiente de entradas externas (arquivos, variáveis de
  ambiente, argumentos de CLI, respostas de serviços).
- Autenticação e autorização, quando aplicáveis.
- Dependências vulneráveis: sem autorização para consulta remota, relate
  `NÃO VERIFICADO` (ver `safe-verification.md`).

## 5. Desempenho e escalabilidade

Só aponte problema com **evidência**: análise de complexidade, padrão
comprovadamente custoso para o volume realista, ou medição. Caso contrário,
recomende o benchmark e o cenário (tamanho de entrada, métrica, ambiente).

- Complexidade algorítmica (laços aninhados sobre coleções grandes, busca
  linear repetida, concatenação quadrática de strings).
- Memória: leitura integral de arquivos ou tabelas grandes, `collect()`/
  `toPandas()` em dados distribuídos, cópias desnecessárias, listas onde um
  gerador bastaria, ausência de lotes.
- E/S: operações repetidas por item, consultas redundantes (N+1), abertura
  repetida de arquivos ou conexões.
- Paralelismo: processamento sequencial onde há independência clara **e**
  ganho relevante; ou paralelismo sem limite que sature recursos.
- Gerenciamento de conexões, pools e limites de memória/descritores.
- Em Spark/Pandas: materializações forçadas, *shuffles* evitáveis, UDFs onde
  funções nativas bastam, partições inadequadas — somente com o contexto de
  uso confirmado no código.
- Não recomende otimização prematura nem micro-otimizações.

## 6. Gerenciamento de recursos e falhas parciais

- Arquivos, conexões, sessões, locks e processos fechados em todos os
  caminhos (incluindo exceções): `with`, `try/finally`.
- Arquivos temporários removidos em falha e em interrupção
  (`SIGINT`/`SIGTERM`, `KeyboardInterrupt`); sem remoção de dados que não
  pertencem à execução.
- Timeouts em chamadas de rede e subprocessos; comportamento após timeout.
- Falhas parciais: escrita não atômica (gravar em temporário e renomear),
  estado inconsistente após exceção, retomada segura.
- Idempotência quando a operação puder ser repetida; sobrescrita de saídas e
  efeitos de reexecução.

## 7. Dependências e empacotamento

- Dependências declaradas versus efetivamente importadas: ausentes, não
  utilizadas, de desenvolvimento usadas em produção, extras opcionais
  documentados.
- Restrições de versão compatíveis com o Python mínimo e entre si; limites sem
  justificativa que quebrem a instalação.
- Reprodutibilidade: existência e coerência do lock com o manifesto;
  manifestos divergentes (`pyproject.toml` e `requirements*.txt`).
- Metadados do pacote (`[project]`, versão, `requires-python`, classificadores,
  pontos de entrada), configuração de build, layout de pacotes, arquivos
  incluídos ou omitidos na distribuição.
- Dependências transitivas relevantes (por exemplo, conflito de versões).
- **Não** recomende atualizar dependências só porque existe versão mais nova;
  exija justificativa técnica (correção de segurança, incompatibilidade,
  defeito conhecido).

## 8. Testes automatizados

- Existência, organização e execução dos testes relacionados ao diff.
- Cobertura dos **caminhos críticos novos ou alterados**: sucesso, erro,
  condições de contorno, entradas vazias/nulas, regressão do defeito
  corrigido. A cobertura percentual é apenas um indício.
- Qualidade das asserções: testes sem `assert`, asserções fracas
  (`is not None`, apenas "não levantou exceção"), `assert True`, resultados
  comparados com a própria implementação, testes que passariam mesmo com o
  código quebrado.
- Isolamento e determinismo: ordem de execução, estado global, dependência de
  relógio, rede, diretório corrente, aleatoriedade sem semente, `sleep`.
- Fixtures e mocks: mocks que escondem o comportamento real, patch no local
  errado, fixtures com escopo indevido, arquivos temporários não limpos.
- Dependência de serviços externos ou dados reais sem marcação adequada.
- Testes `skip`/`xfail` introduzidos sem justificativa; testes removidos ou
  enfraquecidos no PR.
- Funcionalidade nova sem teste correspondente.

## 9. Documentação

Compare a documentação com o código **no escopo do diff e no que ele
afeta**. Aponte somente divergências, omissões críticas e contradições.

- Instalação, requisitos, versões suportadas e instruções de testes.
- Exemplos de uso: sintaxe, imports, assinaturas, parâmetros e saídas
  coerentes com o código atual.
- CLI: opções, valores padrão, códigos de saída, mensagens.
- Variáveis de ambiente e arquivos de configuração, chaves e formatos.
- Interfaces públicas: parâmetros, retornos, exceções, valores padrão.
- Limitações conhecidas, dependências externas e compatibilidade.
- Links e âncoras internas, nomes de arquivos renomeados ou removidos,
  `CHANGELOG` quando o projeto o mantém.
- Docstrings que contradizem a implementação.
- Não peça documentação adicional sem necessidade demonstrável.

## 10. Observabilidade e diagnóstico

- Logging adequado: níveis coerentes, mensagens acionáveis, contexto
  suficiente para diagnosticar, sem segredos nem dados sensíveis.
- Exceções com contexto preservado (`raise ... from`), sem engolir erros.
- Falhas operacionais distinguíveis de erros de uso.
- Execução não interativa: ausência de prompts bloqueantes, comportamento
  sem TTY, `stdout`/`stderr` usados corretamente.
- Códigos de saída de scripts e CLI: `0` apenas em sucesso real; códigos
  distintos e documentados para falhas; tratamento de sinais.

## 11. Integração e prontidão para o PR

- Estado do repositório: alterações não commitadas, arquivos não rastreados
  relevantes, arquivos removidos acidentalmente.
- Arquivos gerados, temporários, caches, ambientes virtuais, dados, binários,
  notebooks com saídas pesadas, configurações locais e segredos versionados.
- Consistência do `.gitignore` com o que o projeto gera.
- Alterações não relacionadas ao objetivo do PR (ruído, reformatações em
  massa, mudanças de configuração incidentais).
- Compatibilidade com CI/CD: comandos de build e teste, versões de Python
  testadas, passos que o PR pode quebrar.
- Breaking changes e compatibilidade retroativa: mudança de assinatura,
  renomeação, remoção de interface pública, mudança de formato de entrada ou
  saída, alteração de comportamento padrão; verifique `__all__`, exports,
  documentação, versão e `CHANGELOG`.
- Coerência entre as alterações e o objetivo declarado (mensagens de commit,
  issue, descrição do PR, quando disponíveis).
- Documentação e testes atualizados junto com as mudanças de interface.
