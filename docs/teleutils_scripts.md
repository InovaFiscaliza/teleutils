# Referência dos scripts Bash

Os dois scripts copiam dados para uma pasta local sem modificar a origem.
Execute os exemplos na raiz do repositório, com Bash 4.4 ou superior.
Não é necessário instalar o pacote Python nem iniciar uma sessão Spark.

| Para copiar | Script | Se o destino já existe |
| :-- | :-- | :-- |
| CDRs de uma semana, organizados por categoria | [copy_cdr_to_local.sh](#cópia-semanal-de-cdrs) | Ignora arquivos de mesmo tamanho e registra erro se o tamanho divergir. |
| Itens `.parquet` de um Volume do Databricks | [copy_from_databricks.sh](#cópia-do-databricks) | Ignora o item sem comparar tamanho ou conteúdo; um destino que surja durante a cópia é preservado. |

Ambos aceitam `--help` ou `-h`. Informe cada opção com valor uma única vez,
seguida de um valor não vazio que não comece com `--`.

## Cópia semanal de CDRs

[copy_cdr_to_local.sh](../scripts/copy_cdr_to_local.sh) seleciona arquivos
das categorias `text` e `teleparser` e grava cada um em
`DESTINO/SEMANA/destination_folder/arquivo`. Requer `jq` e as ferramentas
GNU `find`, `cp`, `mv`, `rm`, `mkdir`, `mktemp`, `realpath`, `df`, `tail`,
`sync` e `nproc`. O destino deve ficar em sistema de arquivos local: a
publicação usa `mv -n`, que depende de rename atômico sem sobrescrita e não
tem essa garantia em alguns sistemas de arquivos de rede. O cabeçalho do
script detalha a estratégia de desempenho.

### Uso

```bash
./scripts/copy_cdr_to_local.sh --config ARQUIVO --week-dir SemanaNUMERO [OPÇÕES]
```

| Opção | Obrigatória | Função |
| :-- | :-- | :-- |
| `--config ARQUIVO` | Sim | Lê um objeto JSON com as bases, o destino e os mapeamentos. |
| `--week-dir NOME` | Sim | Acrescenta a semana (`Semana` seguida de dígitos) às bases e ao destino. |
| `--text-source-folder CAMINHO` | Não | Substitui a base de `text`, sem incluir a semana. |
| `--teleparser-source-folder CAMINHO` | Não | Substitui a base de `teleparser`, sem incluir a semana. |
| `--destination CAMINHO` | Não | Substitui `local_config.destination`. |
| `--jobs N` | Não | Define de 1 a 256 cópias simultâneas. Sem a opção, usa `local_config.jobs` ou, na ausência da chave, `min(nproc, 8)`. |
| `--dry-run` | Não | Lista o plano e consulta o destino sem criar pastas nem copiar arquivos. |

Se informar apenas uma base na linha de comando, o script seleciona somente
essa categoria. Sem substituições ou com as duas bases, seleciona ambas.

Adapte os caminhos e mapeamentos do [JSON de exemplo](../scripts/uploader.config.example.json)
ao ambiente. Confira as linhas `PLAN` e o código de saída antes de repetir
o comando sem `--dry-run` para efetivar a cópia:

```bash
./scripts/copy_cdr_to_local.sh \
  --config scripts/uploader.config.example.json --week-dir Semana110 \
  --destination /dados/cdr --dry-run
```

### Configuração JSON

| Chave | Descrição |
| :-- | :-- |
| `local_config.teleparser_source_folder`, `local_config.text_source_folder` | Diretórios base de origem; o script acrescenta `--week-dir`. |
| `folder_mapping.text[]`, `folder_mapping.teleparser[]` | Objetos com `source_folder` (aceita curingas), `destination_folder` e `pattern`. |
| `local_config.destination` | Diretório local de destino quando `--destination` não é informado. |
| `local_config.jobs` | Cópias simultâneas (1 a 256). |
| `local_config.batchsize` | Máximo de arquivos por chamada de `cp`. Padrão: 100. |

Se faltar a base de uma categoria selecionada tanto na linha de comando
quanto no JSON, ou se `folder_mapping.<categoria>` estiver ausente, for `null`
ou uma lista vazia, o script emite um aviso `[WARN]` e ignora essa categoria
sem registrar erro. Por exemplo, com apenas `folder_mapping.text`, copia
somente os arquivos `text`. Se nenhuma categoria puder ser processada,
encerra com código `2`.

### Regras da cópia semanal

- O destino não pode coincidir nem se sobrepor ao diretório semanal de origem.
- O script não sobrescreve arquivos existentes. Se o tamanho for igual,
  considera o arquivo já copiado; se for diferente, registra um erro.
  A mesma regra vale para um destino que surja durante a execução (por
  exemplo, outro processo no mesmo destino): ele é preservado e não conta
  como transferido. O script nunca remove arquivos finais; só limpa os
  estágios `.partial.XXXXXX` que ele próprio criou. Estágios deixados por
  execuções mortas à força (`SIGKILL`, queda do servidor) não são removidos:
  o script avisa sobre os que têm mais de 12 horas, e eles devem ser apagados
  manualmente após confirmar que nenhuma execução está em andamento.
- Cada arquivo é gravado em disco (`sync`) antes de ser publicado, e o
  diretório de destino é sincronizado em seguida.
- Se um arquivo de origem mudar de tamanho durante a cópia, apenas ele é
  rejeitado (`files_rejected`); os demais arquivos do lote são publicados e o
  status final é `PARTIAL_SUCCESS`. Se o `cp` falhar, o lote inteiro não é
  publicado.
- Links simbólicos que correspondem ao padrão não são seguidos e geram erro.
- Em `teleparser`, todo diretório de segundo nível da semana deve corresponder
  a algum `source_folder` de exatamente dois componentes, comparando
  componente a componente. Diretórios ocultos só correspondem a padrões que
  comecem com `.`. Caso contrário, o script bloqueia a categoria e
  mantém seus mapeamentos pendentes.

### Testes dos scripts de cópia

Com o Bats instalado, execute (os testes usam diretórios temporários e um
`databricks` simulado, sem acessar serviços externos):

```bash
bats tests/shell/copy_cdr_to_local.bats tests/shell/copy_from_databricks.bats
```

## Cópia do Databricks

[copy_from_databricks.sh](../scripts/copy_from_databricks.sh) requer `find`,
`jq`, `mkdir`, `mktemp`, `mv`, `rm`, `sort`, `stat` e o Databricks CLI
(`databricks`) autenticado com permissão para listar e ler a origem. O usuário
local precisa poder escrever no destino, que deve ficar em sistema de arquivos
local.

| Opção | Obrigatória | Função e padrão |
| :-- | :-- | :-- |
| `--from CAMINHO` | Não | Diretório remoto. Por padrão, usa o caminho definido em `DEFAULT_FROM`, que termina em `cdr_processado/transformado`. |
| `--to CAMINHO` | Não | Pasta local, criada se necessário. O padrão é o diretório atual (`.`). |

Substitua o caminho fictício pelo diretório que contém os Parquets. **O comando
inicia a cópia**: este script não aceita `--dry-run`.

```bash
./scripts/copy_from_databricks.sh \
  --from dbfs:/Volumes/catalogo/esquema/volume/cdr \
  --to /dados/cdr_local
```

O script lista apenas o primeiro nível da origem com `databricks fs ls -o json`.
Para cada nome terminado em `.parquet`, usa `databricks fs cp -r` para copiar
o item inteiro, inclusive as partes de um dataset armazenado como diretório.
Não procura Parquets dentro de pastas com outros sufixos.
A resposta JSON é validada antes do uso: deve ser um array de objetos com
`name` não vazio (`is_directory` e `size`, se presentes, devem ser booleano e
número). `[]` é uma origem vazia válida (apenas um aviso); qualquer outro
formato encerra com erro e código diferente de zero. Nomes com barra invertida
são decodificados para que o inventário remoto coincida com o local.

**Restrição de nomes (COR-02):** este projeto não oferece suporte a nomes de
arquivos ou diretórios que contenham tabulações ou quebras de linha, inclusive
no final do nome. Os arquivos processados seguem uma convenção de nomenclatura
sem esses caracteres. A implementação atual não valida explicitamente essa
restrição: caso uma entrada fora desse padrão seja recebida, a comparação dos
inventários pode falhar ou produzir resultados incorretos. Por isso, não se
deve interpretar uma execução bem-sucedida como garantia de suporte a esses
nomes. O tratamento genérico desses caracteres permanece fora do escopo.

Se `DESTINO/nome.parquet` já existir, uma nova execução **não atualiza nem
repara** esse item. Para obter outra versão, escolha um destino vazio.
O script copia cada item para um estágio exclusivo `DESTINO/.partial.XXXXXX`
(criado com `mktemp -d`) e confere a cópia contra a origem antes de publicá-la.
Um arquivo deve ter o tamanho listado; um diretório deve ter o mesmo inventário
recursivo (caminhos relativos, tipos e tamanhos dos arquivos), o que detecta
arquivos ausentes, a mais, vazios ou truncados mesmo quando o número de entradas
coincide. Qualquer divergência impede a publicação e conta como falha. Só então o
item é publicado com
`mv -nT`, que nunca substitui nem aninha dentro de um destino existente. Se o
destino surgir durante a cópia, ele é preservado, o estágio é descartado e o
item conta em `files_skipped` com um aviso. Como os estágios são exclusivos,
execuções simultâneas no mesmo destino não colidem. O estágio é removido ao
fim de cada item, também em caso de falha ou interrupção; estágios de
execuções mortas à força ficam no destino e devem ser removidos manualmente.
Se a origem não tiver nenhum item `.parquet`, o script emite um aviso.

Se uma cópia falhar, o script registra o erro e continua com os demais itens.
Se não conseguir criar o destino ou listar a origem, encerra a execução.

## Relatório e códigos de saída

Os scripts enviam logs no formato `[NÍVEL] mensagem` para `stderr` e o
`FINAL REPORT` para `stdout`.
A ajuda e os erros de argumentos não geram relatório.

| Script | Campos para acompanhar a execução |
| :-- | :-- |
| Cópia semanal | `files_selected`, `files_existing`, `files_planned`, `files_transferred`, `files_rejected`, `files_unconfirmed`, `pending_mappings` e `collisions`. `files_rejected` conta arquivos que o lote não publicou por divergência de tamanho ou falha do lote, já registrada como erro. `files_unconfirmed` conta arquivos de destino com o tamanho planejado e sem registro de publicação, pertencentes a um lote que perdeu o manifesto de publicação (os demais lotes não são afetados): o arquivo é preservado, mas não é possível afirmar se foi copiado por esta execução. O registro alternativo é gravado em arquivo temporário e só recebe o nome final depois de completo; se não puder ser gravado por inteiro, o script não consegue isolar o lote e aplica a mesma regra a todos os lotes da execução. |
| Databricks | `from`, `to`, `files_copied` e `files_skipped`. Cada diretório `.parquet` conta como um item, não como uma cópia por arquivo interno. |
| Ambos | `failures`, `duration_seconds` e `status`. |

`SUCCESS` indica conclusão sem falhas nem pendências. `PARTIAL_SUCCESS`
indica que houve problemas, mas ao menos um item foi copiado ou já existia.
`FAILED` indica falha. Na simulação semanal, `DRY_RUN` identifica o modo,
não o sucesso: verifique também o código de saída.

| Código | Significado |
| :-- | :-- |
| `0` | Ajuda ou execução sem falhas nem pendências, inclusive quando não há itens novos. |
| `1` | Falha operacional, colisão de destino, falta de espaço ou mapeamento semanal pendente, inclusive em caso de sucesso parcial. |
| `2` | Argumentos, configuração ou ambiente inválidos, como a ausência do comando `databricks` na cópia remota. |
| `129` / `130` / `131` / `143` | Interrupção por `SIGHUP` / `SIGINT` / `SIGQUIT` / `SIGTERM`, respectivamente (a cópia do Databricks não trata `SIGQUIT`). |
