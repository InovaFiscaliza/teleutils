# Cópia semanal de CDRs para uma pasta local

O script Bash [scripts/copy_cdr_to_local.sh](../scripts/copy_cdr_to_local.sh)
copia os CDRs de uma semana (`SemanaNNN`) das categorias `text` e `teleparser`
para uma pasta local, sem alterar a origem. O cabeçalho do script documenta
em detalhe as regras, a estratégia de desempenho e os códigos de saída.

## Pré-requisitos

Bash 4.4 ou superior, `jq` e as ferramentas GNU `find`, `cp`, `mv`, `rm`,
`mkdir`, `mktemp`, `realpath`, `df`, `tail` e `nproc`.

## Uso

```bash
./scripts/copy_cdr_to_local.sh --config ARQUIVO --week-dir SemanaNUMERO [OPÇÕES]
```

| Opção | Descrição |
| :-- | :-- |
| `--config ARQUIVO` | Obrigatória. Arquivo JSON de configuração. |
| `--week-dir NOME` | Obrigatória. Semana no formato `Semana` + dígitos. |
| `--teleparser-source-folder CAMINHO` | Substitui o diretório base da categoria `teleparser`. |
| `--text-source-folder CAMINHO` | Substitui o diretório base da categoria `text`. |
| `--destination CAMINHO` | Diretório local de destino; a semana é acrescentada. Substitui `local_config.destination`. |
| `--jobs N` | Cópias simultâneas (1 a 256). Substitui `local_config.jobs`. Padrão: `min(nproc, 8)`. |
| `--dry-run` | Planeja e consulta o destino, sem copiar nem criar. |

Sem `--teleparser-source-folder` e sem `--text-source-folder`, as duas categorias são
processadas. Informar apenas uma das opções restringe o processamento a essa
categoria.

## Configuração JSON

Exemplo completo em
[scripts/uploader.config.example.json](../scripts/uploader.config.example.json).

| Chave | Descrição |
| :-- | :-- |
| `local_config.teleparser_source_folder`, `local_config.text_source_folder` | Diretórios base de origem; o script acrescenta `--week-dir`. |
| `folder_mapping.text[]`, `folder_mapping.teleparser[]` | Objetos com `source_folder` (aceita curingas), `destination_folder` e `pattern`. |
| `local_config.destination` | Diretório local de destino quando `--destination` não é informado. |
| `local_config.jobs` | Cópias simultâneas (1 a 256). |
| `local_config.batchsize` | Máximo de arquivos por chamada `cp`. Padrão: 100. |

### Parâmetros ausentes

Cada categoria é independente. Se uma categoria selecionada não tiver diretório
base (opção ou `local_config.<categoria>_source_folder`) ou não tiver `folder_mapping.<categoria>`
(ausente, `null` ou lista vazia), o script registra um aviso `[WARN]`, ignora
essa categoria e continua com as demais, sem erro. Por exemplo, uma
configuração com apenas `folder_mapping.text` copia somente os arquivos `text`.
Se nenhuma categoria puder ser processada, o script encerra com código 2.

## Regras principais

- Alvo: `DESTINO/SEMANA/destination_folder/arquivo`.
- Arquivos de destino existentes nunca são sobrescritos: mesmo tamanho conta
  como existente (execução idempotente) e tamanho diferente é erro.
- Links simbólicos que casam com o padrão não são seguidos e são reportados
  como erro.
- Na categoria `teleparser`, todo diretório de segundo nível da semana deve
  corresponder a algum `source_folder`; caso contrário a categoria é bloqueada
  e seus mapeamentos ficam pendentes.
- O destino não pode coincidir nem se sobrepor ao diretório semanal de origem.

## Saída e códigos de saída

Os logs vão para `stderr` no formato `[NÍVEL] mensagem`; o `FINAL REPORT`
(com `status` `SUCCESS`, `PARTIAL_SUCCESS`, `FAILED` ou `DRY_RUN`) vai para
`stdout`.

| Código | Significado |
| :-- | :-- |
| 0 | Sem falhas nem mapeamentos pendentes (inclui `--dry-run`) ou `--help`. |
| 1 | Falhas operacionais, colisões, falta de espaço ou mapeamentos pendentes. |
| 2 | Uso, configuração ou ambiente inválidos. |
| 130 / 143 | Interrompido por SIGINT / SIGTERM. |

## Testes

```bash
bats tests/shell/copy_cdr_to_local.bats
```
