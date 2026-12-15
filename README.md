[![Ask DeepWiki](./docs/deepwiki-badge.svg)](https://deepwiki.com/InovaFiscaliza/teleutils)

# TeleUtils

Biblioteca Python que transforma registros de chamadas (CDRs) de diferentes prestadoras de telecomunicações brasileiras em um **dataset único e padronizado**, pronto para análise.

Também oferece utilitários para normalizar números telefônicos e validar CNPJs.

## Sumário

[Visão geral](#visão-geral)

<details>
<summary><a href="#início-rápido">Início rápido</a></summary>

- [Pré-requisitos](#pré-requisitos)
- [Instalação](#instalação)
- [Verificação da instalação](#verificação-da-instalação)

</details>

[Como funciona](#como-funciona)

<details>
<summary><a href="#como-usar">Como usar</a></summary>

- [Extrair CDRs (extratores)](#extrair-cdrs-extratores)
- [Transformar CDRs (transformador)](#transformar-cdrs-transformador)
- [Processar lotes de CDRs (orquestrador)](#processar-lotes-de-cdrs-orquestrador)
- [Carregar o resultado em Iceberg](#carregar-o-resultado-em-iceberg)
- [Módulos auxiliares](#módulos-auxiliares)
  - [Normalizar números e validar CNPJ](#normalizar-números-e-validar-cnpj)
  - [Copiar CDRs para uma pasta local](#copiar-cdrs-para-uma-pasta-local)
  - [Copiar Parquets do Databricks](#copiar-parquets-do-databricks)

</details>

[Layouts de CDR suportados](#layouts-de-cdr-suportados)

[Estrutura do projeto](#estrutura-do-projeto)

[Documentação técnica](#documentação-técnica)

[Desenvolvimento](#desenvolvimento)

[Limitações conhecidas](#limitações-conhecidas)

[⬆ Voltar ao topo](#sumário)

## Visão geral

Cada prestadora entrega seus CDRs com colunas, formatos de data e hora e
estruturas diferentes. O TeleUtils lê esses arquivos (Parquet do Teleparser ou
texto), aplica as regras de cada layout e grava um Parquet padronizado com
**39 colunas**, com carga opcional em tabelas Iceberg.

Ele é voltado a quem precisa consolidar CDRs de várias fontes em notebooks
Jupyter ou scripts Python com Apache Spark.

### Componentes

Os módulos principais ficam em `teleutils.core` e formam o pipeline de CDRs. Os
demais são auxiliares e podem ser usados de forma independente.

| Tipo | Módulo | Função |
| :-- | :-- | :-- |
| Principal | `teleutils.core.extractors` | Lê os arquivos de origem (Parquet ou texto) e gera uma estrutura intermediária. |
| Principal | `teleutils.core.transformers` | Aplica as regras de cada layout e gera o dataset padronizado. |
| Principal | `teleutils.core.orchestrators` | Executa extração e transformação de vários arquivos a partir de uma configuração e informa o resultado de cada um. |
| Principal | `teleutils.core.loaders` | Carrega o dataset padronizado em tabelas Iceberg (`TrinoLoader`). |
| Auxiliar | `teleutils.preprocessing` | Extrai números telefônicos brasileiros e valida CNPJ, sem Spark. |
| Auxiliar | `scripts/` | Copia CDRs de pastas semanais ou Parquets do Databricks para uma pasta local. |

[⬆ Voltar ao topo](#sumário)

## Início rápido

### Pré-requisitos

| Requisito | Detalhe |
| :-- | :-- |
| Python | 3.9 ou superior |
| Java | Necessário para os fluxos que usam Apache Spark |
| Git | Para obter o repositório |
| `uv` | Para a instalação e os comandos abaixo; com `pip`, use `python` no ambiente ativado |
| Bash 4.4+ e ferramentas GNU | Para os [scripts de cópia](docs/teleutils_scripts.md); a cópia semanal também requer `jq` |
| Databricks CLI autenticado | Apenas para o script de cópia do Databricks, com acesso de leitura ao Volume |
| Extensões e catálogo Iceberg | Apenas para a carga opcional com `TrinoLoader` |

As dependências Python declaradas no projeto são instaladas automaticamente.

### Instalação

```bash
git clone https://github.com/InovaFiscaliza/teleutils.git
cd teleutils
uv sync
```

Alternativa, em um ambiente virtual já ativado: `python -m pip install .`

### Verificação da instalação

Este comando não inicia o Spark:

```bash
uv run python -c "from teleutils.preprocessing import extract_number; print(extract_number('5511987654321'))"
```

Saída verificada:

```text
ExtractionResult(number='11987654321', success=True)
```

[⬆ Voltar ao topo](#sumário)

## Como funciona

```mermaid
flowchart LR
    subgraph origem["Origem"]
        A[("CDRs brutos<br/>Parquet ou texto")]
    end

    subgraph core["teleutils.core"]
        direction LR
        B["extractors<br/>lê e adapta o layout"]
        C["transformers<br/>aplica as regras do layout"]
        O["orchestrators<br/>coordena extração e transformação"]
        D["loaders<br/>carga em Iceberg (opcional)"]
    end

    I[("Parquet intermediário<br/>(opcional)")]
    F[("Parquet padronizado<br/>39 colunas")]
    T[("Tabela Iceberg")]

    A --> B
    B -. DataFrame .-> C
    B -.-> I -.-> C
    C --> F
    F -.-> D -.-> T
    O -. coordena .-> B
    O -. coordena .-> C
```

1. O **extrator** do layout lê o arquivo e produz uma estrutura intermediária.
   Ele pode gravá-la em Parquet ou repassá-la diretamente ao transformador.
2. O **transformador** padroniza datas, números e demais campos e grava o Parquet padronizado.
3. O **orquestrador** repete essas etapas para vários arquivos, sem interromper o lote quando um item falha.
4. O **loader** (opcional) carrega o resultado em uma tabela Iceberg.

As gravações em Parquet **sobrescrevem o destino**. A carga em Iceberg é
separada e substitui apenas os registros das origens reenviadas.

[⬆ Voltar ao topo](#sumário)

## Como usar

Os exemplos abaixo são ilustrativos: ajuste caminhos e nomes ao seu
ambiente. Parâmetros e contratos completos estão na
[referência da API](docs/teleutils_api.md). Os exemplos a seguir pressupõem uma
`SparkSession` já criada na variável `spark` para as operações com Spark.

### Extrair CDRs (extratores)

O extrator lê o arquivo de origem, seleciona e renomeia as colunas do layout e
grava um Parquet intermediário. Há um extrator para cada formato de origem:

| Classe | Entrada |
| :-- | :-- |
| `CDRParquetExtractor` | Parquet do Teleparser |
| `CDRTextExtractor` | Texto (CSV, delimitado ou de largura fixa) |

```python
from teleutils.core.extractors import CDRParquetExtractor, CDRTextExtractor

# Parquet do Teleparser
parquet_extractor = CDRParquetExtractor(spark)
intermediate = parquet_extractor.extract(
    source_file="dados/prestadora/smp/ericsson/entrada.parquet",
    target_file="saida/intermediario/ericsson",
    cdr_schema="smp_ericsson_gsm",
)

# Arquivos de texto
text_extractor = CDRTextExtractor(spark)
text_intermediate = text_extractor.extract(
    source_folder="dados/prestadora/stfc/huawei_ngn",
    source_file="entrada.csv",  # ou "*.csv" para ler vários arquivos
    target_file="saida/intermediario/huawei_ngn",
    cdr_schema="stfc_huawei_ngn",
)
```

- `cdr_schema` indica o layout (veja [Layouts de CDR suportados](#layouts-de-cdr-suportados)).
- No extrator de texto, `source_folder` é obrigatório também em
  `extract_dataframe`. `source_file` é um nome ou glob, não um caminho ou lista.
- O retorno é o caminho gravado, ou `None` se a entrada não for encontrada (um
  aviso é registrado e nada é gravado). Verifique o retorno antes da próxima etapa.
- A hierarquia `.../prestadora/servico/tipo_cdr/arquivo` permite inferir metadados.
  `operator`, `service` e `cdr_type` substituem a inferência dos três diretórios;
  `_tipo_cdr` do layout tem prioridade sobre `cdr_type`.
- O destino é sobrescrito se já existir.

### Transformar CDRs (transformador)

O transformador gera o [dataset de 39 colunas](docs/teleutils_modelo_de_dados.md).
Use o método `transform_<layout>` correspondente à extração anterior:

```python
from teleutils.core.transformers import CDRTransformer

if intermediate is None:
    raise FileNotFoundError("Nenhum Parquet de origem foi encontrado.")

transformer = CDRTransformer(spark)
result = transformer.transform_smp_ericsson_gsm(
    source_file=intermediate,  # retorno da extração
    target_file="saida/padronizado/ericsson",
)
print(result)  # caminho do Parquet padronizado
```

- `source_file` aceita o Parquet intermediário ou um DataFrame (veja abaixo).
- O Parquet final é particionado por `no_tipo_chamada` e sobrescreve o destino
  se ele já existir.
- Os layouts `stfc_tropico_lega_claro` e `stfc_tropico_legb_claro` usam
  aliases do mesmo método de transformação.

Para evitar gravar o Parquet intermediário, use `extract_dataframe` (disponível
nos dois extratores) e passe o DataFrame ao transformador. Nesse modo, crie o
extrator com a sessão do transformador (`transformer.spark`):

```python
from teleutils.core.extractors import CDRParquetExtractor
from teleutils.core.transformers import CDRTransformer

transformer = CDRTransformer(spark)
extractor = CDRParquetExtractor(transformer.spark)

df = extractor.extract_dataframe(
    source_file="dados/prestadora/smp/ericsson/entrada.parquet",
    cdr_schema="smp_ericsson_gsm",
)
if df is not None:  # None: entrada não encontrada
    transformer.transform_smp_ericsson_gsm(
        source_file=df,
        target_file="saida/padronizado/ericsson",
    )
```

DataFrames criados em outra sessão Spark são rejeitados.

### Processar lotes de CDRs (orquestrador)

O orquestrador executa a extração e a transformação de cada item do lote em
sequência. Em notebooks, passe a `run_etl` uma lista de configurações:

| Campo | Obrigatório | Descrição |
| :-- | :-- | :-- |
| `source_folder` | Sim | Pasta com os arquivos de origem. |
| `source_file` | Sim | Nome ou glob relativo a `source_folder` (por exemplo, `*.gz`). A chave antiga `pattern` é aceita com aviso de depreciação; não use as duas juntas. |
| `schema` | Sim | Layout do CDR (veja [Layouts de CDR suportados](#layouts-de-cdr-suportados)). |
| `extracted_folder` | Só no modo materializado | Pasta de destino dos dados extraídos. |
| `transformed_folder` | Sim | Pasta de destino dos dados padronizados. |
| `output_file_prefix` | Sim | Prefixo dos nomes de saída (`<prefixo>_extracted.parquet` e `<prefixo>_transformed.parquet`). |
| `operator`, `service`, `cdr_type` | Não | Metadados da origem; quando omitidos, são inferidos da estrutura `.../operator/service/cdr_type/arquivo`. |
| `storage_type` | Não | `"databricks"` (padrão, para volumes Unity Catalog) ou `"local"` (para caminhos absolutos Linux). |

```python
from teleutils.core.orchestrators import run_etl

cdr_config = [{
    "storage_type": "local",
    "source_folder": "/dados/cdr/bruto/algar/stfc/huawei_ngn",
    "source_file": "*.gz",
    "schema": "stfc_huawei_ngn",
    "extracted_folder": "/dados/cdr/extraido",
    "transformed_folder": "/dados/cdr/transformado",
    "output_file_prefix": "algar_huawei_ngn",
}]

report = run_etl(cdr_config, spark=spark)
print(report.total, report.successes, report.validation_errors, report.execution_errors)
```

- confira o relatório (`report.items`): o término do lote não significa que todos
  os itens tiveram sucesso;
- um mesmo item usa um único tipo de armazenamento para origem e destinos;
- para ler a configuração de um JSON em caminho absoluto Linux, use
  `load_etl_configs`; para listar arquivos em volumes, use `list_databricks_files`;
- `run_etl(..., materialize_intermediate=False)` dispensa o Parquet
  intermediário e `extracted_folder`.

Em compute Databricks habilitado para Unity Catalog, use caminhos completos de
volume para a origem e os destinos:

```python
from teleutils.core.orchestrators import run_etl

config = {
    "storage_type": "databricks",
    "source_folder": "/Volumes/catalogo/schema/volume/bruto",
    "source_file": "*.gz",
    "schema": "stfc_huawei_ngn",
    "extracted_folder": "/Volumes/catalogo/schema/volume/extraido",
    "transformed_folder": "/Volumes/catalogo/schema/volume/transformado",
    "output_file_prefix": "lote",
    "operator": "exemplo", "service": "stfc", "cdr_type": "ngn",
}
report = run_etl([config], spark=spark)
```

São necessários Databricks Runtime 13.3 LTS ou superior e permissões sobre o
volume; confira também as limitações e os pré-requisitos na
[referência da API](docs/teleutils_api.md#teleutilscoreorchestrators).

### Carregar o resultado em Iceberg

O `TrinoLoader` carrega o Parquet padronizado em uma tabela Iceberg, substituindo
as origens reenviadas. Use uma sessão Spark com extensões e catálogo Iceberg
compartilhado com o Trino:

```python
from teleutils.core.loaders import TrinoLoader

loader = TrinoLoader(spark)
loader.upsert_iceberg(
    "/dados/cdr_padronizado.parquet",
    "catalogo.schema.chamadas",
)
```

- Origens novas (`no_arquivo_origem`) são inseridas; em recargas, só as linhas
  das origens presentes na entrada são excluídas antes da inserção.
- Cada nome deve identificar uma única origem por tabela, e a entrada deve
  conter todas as linhas das origens que apresenta.
- Exclusão e inserção têm commits separados: se a inserção falhar, reprocesse a
  mesma entrada completa.
- Serialize as escritas no destino; não há tabela de controle nem `MERGE`.

Mais detalhes na [referência da API](docs/teleutils_api.md#teleutilscoreloaders).

### Módulos auxiliares

Além do pipeline de CDRs, o projeto inclui utilitários independentes, que não
dependem do Spark nem uns dos outros:

| Utilitário | Para que serve |
| :-- | :-- |
| `teleutils.preprocessing` | Normalizar números telefônicos e validar CNPJ. |
| [`copy_cdr_to_local.sh`](scripts/copy_cdr_to_local.sh) | Copiar os CDRs de uma semana conforme uma configuração JSON. |
| [`copy_from_databricks.sh`](scripts/copy_from_databricks.sh) | Copiar Parquets de um Volume do Databricks para uma pasta local. |

#### Normalizar números e validar CNPJ

```python
from teleutils.preprocessing import extract_number, is_valid_cnpj

result = extract_number("5511987654321")
print(result.number, result.success)  # 11987654321 True

is_valid_cnpj("11.222.333/0001-81")  # True
```

`extract_number` retorna o número extraído e um indicador de sucesso. Se a
extração falhar, retorna o valor original ou, para entrada vazia, o sentinela
`5599999999999`, com `success=False`. `is_valid_cnpj`
aceita CNPJ numérico e alfanumérico.

#### Copiar CDRs para uma pasta local

O script `scripts/copy_cdr_to_local.sh` seleciona os CDRs de uma semana
(`SemanaNNN`) e os copia para uma pasta local, sem alterar a origem. Usa um
arquivo de configuração JSON (`scripts/uploader.config.example.json`) e aceita
`--dry-run` (planeja sem copiar) e `--help`. Categorias (`text`, `teleparser`)
sem pasta de origem ou sem `folder_mapping` na configuração são ignoradas com
aviso, e as demais são copiadas normalmente. Requer Bash 4.4 e `jq`.

```bash
./scripts/copy_cdr_to_local.sh \
  --config scripts/uploader.config.example.json --week-dir Semana110 \
  --destination /dados/cdr --dry-run
```

O formato do JSON, as opções e os códigos de saída estão em
[Cópia semanal de CDRs](docs/teleutils_scripts.md#cópia-semanal-de-cdrs).

#### Copiar Parquets do Databricks

Informe o diretório remoto em `--from` e a pasta local em `--to`.
O script copia os itens `.parquet` diretamente listados na origem e ignora
os que já existem no destino, sem verificar o conteúdo.

```bash
./scripts/copy_from_databricks.sh \
  --from dbfs:/Volumes/catalogo/esquema/volume/cdr \
  --to /dados/cdr_local
```

O comando inicia a cópia sem simulação. Consulte os valores padrão e os
códigos de saída na [referência dos scripts Bash](docs/teleutils_scripts.md#cópia-do-databricks).

[⬆ Voltar ao topo](#sumário)

## Layouts de CDR suportados

São 17 layouts, informados no campo `schema` (ou em `cdr_schema`):

| Formato de origem | Layouts |
| :-- | :-- |
| Parquet (Teleparser) | `smp_ericsson_gsm`, `smp_nokia_gsm`, `smp_huawei_volte_tim`, `smp_ericsson_volte_vivo`, `stfc_italtel_ngn_tim`, `stfc_sigma_claro` |
| Texto (CSV, delimitado ou largura fixa) | `stfc_huawei_ngn`, `stfc_huawei_ngn_tim`, `stfc_fcdr_vivo`, `stfc_7n_oi`, `stfc_tropico_oi`, `stfc_axe_claro`, `stfc_pcl_claro`, `stfc_tropico_lega_claro`, `stfc_tropico_legb_claro`, `stfc_pit_claro`, `stfc_ss8bf_claro` |

[⬆ Voltar ao topo](#sumário)

## Estrutura do projeto

```text
teleutils/
├── src/teleutils/
│   ├── core/
│   │   ├── extractors/       # leitura dos CDRs e catálogo de layouts
│   │   ├── transformers/     # regras de transformação e dataset final
│   │   ├── orchestrators/    # execução em lote a partir de configuração
│   │   └── loaders/          # carga em Iceberg
│   ├── preprocessing/        # números telefônicos e CNPJ
│   └── robocalls/            # pacote depreciado
├── scripts/                  # cópia semanal de CDRs e download de Parquets do Databricks
├── examples/                 # notebooks e configurações locais e Databricks
├── docs/                     # documentação técnica
├── tests/                    # testes automatizados
└── pyproject.toml            # metadados e dependências
```

[⬆ Voltar ao topo](#sumário)

## Documentação técnica

| Documento | Descrição |
| :-- | :-- |
| [Referência da API](docs/teleutils_api.md) | Interfaces públicas, parâmetros, retornos, erros e efeitos colaterais. |
| [Modelo de dados dos CDRs](docs/teleutils_modelo_de_dados.md) | Campos do contrato final dos transformadores e seus significados. |
| [Linhagem e transformações dos dados](docs/teleutils_linhagem_transformacoes_dados.md) | Origem, regras de transformação e destino das colunas dos CDRs. |
| [Referência dos scripts Bash](docs/teleutils_scripts.md) | Opções, configuração JSON, mapeamentos, exemplos, relatórios, códigos de saída e testes. |

[⬆ Voltar ao topo](#sumário)

## Desenvolvimento

```bash
uv sync --all-groups
uv run pytest
```

O grupo `dev` de `pyproject.toml` inclui `pytest`, `ruff` e `pre-commit`; os
hooks de `.pre-commit-config.yaml` executam `ruff`, `mypy`, `nbstripout` e
verificações básicas. Para testar o script de cópia semanal, use Bats:

```bash
bats tests/shell/copy_cdr_to_local.bats
```

[⬆ Voltar ao topo](#sumário)

## Limitações conhecidas

- O orquestrador não oferece transação entre etapas, retentativas, paralelismo,
  retomada automática nem carga em Iceberg; saídas parciais não são removidas.
- Os testes em Spark local não validam acesso a volumes Unity Catalog.
- `CDRTransformer.transform` não localiza os métodos de layout da instância: use
  `transform_<layout>` ou o orquestrador.
- A carga em Iceberg não é atômica: `DELETE` e `INSERT` são commits separados e
  não há rollback automático.
- Não há CLI Python. Os scripts Bash de cópia são independentes do pacote.
