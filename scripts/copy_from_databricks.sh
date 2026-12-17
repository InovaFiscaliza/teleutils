#!/usr/bin/env bash

# =============================================================================
# Descrição:
#   Copia para uma pasta local os arquivos Parquet de um diretório de Volume
#   do Databricks, ignorando os que já existem no destino. Cada item listado
#   na origem que termina em ".parquet" é copiado de forma recursiva (um
#   Parquet pode ser um diretório).
#
# Uso:
#   copy_from_databricks.sh [OPÇÕES]
#
# Opções:
#   --from CAMINHO   Diretório de origem no Databricks (por exemplo,
#                    dbfs:/Volumes/...). Padrão: DEFAULT_FROM.
#   --to CAMINHO     Diretório local de destino; criado se não existir.
#                    Padrão: diretório atual.
#   --help, -h       Exibe a ajuda e encerra com código 0.
#   Cada opção com valor pode ser informada uma única vez e exige valor
#   não vazio que não comece com "--".
#
# Dependências:
#   Bash 4.4 ou superior, Databricks CLI ("databricks") autenticado, jq e as
#   ferramentas GNU find, mkdir, mktemp, mv, rm, sort e stat. O destino deve
#   estar em sistema de arquivos local (o "mv -n" depende de rename sem
#   substituição).
#
# Regras principais:
#   - Alvo local: DESTINO/nome.parquet.
#   - Itens de destino existentes nunca são sobrescritos nem verificados; a
#     execução é idempotente.
#   - Cada item é copiado para um estágio exclusivo ".partial.XXXXXX" (criado
#     com "mktemp -d" no destino; execuções simultâneas nunca compartilham
#     estágio) e validado contra a origem ("databricks fs ls -o json"): um
#     arquivo deve ter o tamanho listado; um diretório deve ter o mesmo
#     inventário recursivo (caminhos relativos, tipos e tamanhos de arquivo),
#     o que detecta truncamento mesmo com o mesmo número de entradas. Só então
#     é publicado com "mv -nT" (rename atômico, sem
#     substituir nem aninhar). Se o destino surgir durante a cópia, ele é
#     preservado, o item conta como ignorado e o estágio é descartado. O
#     estágio é removido em falha ou interrupção; após SIGKILL ou queda do
#     servidor ele permanece e deve ser removido manualmente.
#   - Os arquivos de origem não são modificados.
#
# Entradas e saídas:
#   stdout  Relatório final ("FINAL REPORT") e ajuda (--help).
#   stderr  Mensagens de log no formato "[NÍVEL] mensagem".
#   Efeito colateral: arquivos gravados no destino.
#
# Status final (campo "status" do relatório):
#   SUCCESS, PARTIAL_SUCCESS e FAILED.
#
# Códigos de saída:
#   0    Nenhuma falha, ou --help.
#   1    Falhas na listagem da origem ou na cópia de algum item.
#   2    Uso ou ambiente inválidos.
#   129  Interrompido por SIGHUP.
#   130  Interrompido por SIGINT.
#   143  Interrompido por SIGTERM.
#
# Exemplo:
#   copy_from_databricks.sh \
#     --from dbfs:/Volumes/catalog/schema/volume/cdr --to /data/cdr_local
# =============================================================================

if (( BASH_VERSINFO[0] < 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] < 4) )); then
    printf 'ERROR: Bash 4.4 or newer is required.\n' >&2
    exit 2
fi
set -o pipefail
export LC_ALL=C

readonly DEFAULT_FROM="dbfs:/Volumes/anatel_sandbox/db_sfi_cdr/volumes_db_sfi_cdr/cdr/cdr_processado/transformado"
readonly DEFAULT_TO="."

# Estado global.
# - option_seen registra as opções com valor já informadas (rejeita repetição).
# - temp_path guarda o estágio em andamento, para limpeza em interrupção.
# - records funciona como "valor de retorno" de list_source.
from="$DEFAULT_FROM" to="$DEFAULT_TO"
started_at=$SECONDS report_enabled=0 final_status="" temp_path=""
files_copied=0 files_skipped=0 failures=0
declare -a records=()
declare -A option_seen=() source_kind=() source_size=()

# -----------------------------------------------------------------------------
# Funções de log e encerramento
#   log NÍVEL FORMATO [ARGS]  Escreve "[NÍVEL] mensagem" em stderr; FORMATO é
#                             um formato printf (%q exibe caminhos sem ambiguidade).
#   error FORMATO [ARGS]      Incrementa failures e registra ERROR; não encerra.
#   fatal CÓDIGO FORMATO ...  Registra o erro, define final_status=FAILED e
#                             encerra com CÓDIGO (o trap EXIT emite o relatório).
# -----------------------------------------------------------------------------
log() {
    local level=$1 format=$2
    shift 2
    # shellcheck disable=SC2059
    printf "[%s] $format\n" "$level" "$@" >&2
}
error() { failures=$((failures + 1)); log ERROR "$@"; }
fatal() { local code=$1; shift; error "$@"; final_status=FAILED; exit "$code"; }

# -----------------------------------------------------------------------------
# Função: usage
#
# Descrição:
#   Escreve o texto de ajuda em stdout (argument_error o redireciona para stderr).
# -----------------------------------------------------------------------------
usage() {
    printf '%s\n' 'Usage: copy_from_databricks.sh [OPTIONS]

Options:
  --from PATH   Databricks source directory (e.g. dbfs:/Volumes/...).
                Default: the cdr_processado/transformado Volume.
  --to PATH     Local destination directory (created if missing).
                Default: current directory.
  --help, -h    Show this help and exit successfully.

Only items ending in .parquet are copied. Existing items are never
overwritten; they are skipped.

Example:
  copy_from_databricks.sh \
    --from dbfs:/Volumes/catalog/schema/volume/cdr --to /data/cdr_local

Exit codes: 0 success; 1 listing or copy failures;
            2 invalid usage/environment; 129/130/143 interrupted.'
}

# -----------------------------------------------------------------------------
# Função: argument_error
#
# Descrição:
#   Trata erro de uso: desabilita o relatório final, registra o erro, escreve a
#   ajuda em stderr e encerra com código 2.
#
# Argumentos:
#   "$@" - Formato e argumentos da mensagem (ver log).
# -----------------------------------------------------------------------------
argument_error() {
    report_enabled=0
    error "$@"
    usage >&2
    exit 2
}

# -----------------------------------------------------------------------------
# Função: report
#
# Descrição:
#   Escreve em stdout o "FINAL REPORT": origem, destino, contadores de itens,
#   falhas, duração e status final.
# -----------------------------------------------------------------------------
# O relatório é chamado indiretamente pelo trap EXIT.
# shellcheck disable=SC2317
report() {
    printf '\nFINAL REPORT\n'
    printf 'from: %q\n' "$from"
    printf 'to: %q\n' "$to"
    printf 'files_copied: %s\nfiles_skipped: %s\nfailures: %s\n' \
        "$files_copied" "$files_skipped" "$failures"
    printf 'duration_seconds: %s\nstatus: %s\n' "$((SECONDS - started_at))" "$final_status"
}

# -----------------------------------------------------------------------------
# Função: on_exit
#
# Descrição:
#   Handler do trap EXIT. Remove o estágio em andamento, se houver, e
#   emite o relatório quando habilitado. Não altera o código de saída.
# -----------------------------------------------------------------------------
# shellcheck disable=SC2317
on_exit() {
    local code=$?
    [[ -z $temp_path ]] || rm -rf -- "$temp_path"
    if (( report_enabled )); then
        if [[ -z $final_status ]]; then
            final_status=FAILED
            log ERROR "Execution ended unexpectedly (exit %s)." "$code"
        fi
        report
    fi
}
trap on_exit EXIT
trap 'final_status=FAILED; error "Interrupted by SIGHUP."; exit 129' HUP
trap 'final_status=FAILED; error "Interrupted by SIGINT."; exit 130' INT
trap 'final_status=FAILED; error "Interrupted by SIGTERM."; exit 143' TERM

# -----------------------------------------------------------------------------
# Função: parse_arguments
#
# Descrição:
#   Interpreta a linha de comando e preenche from e to.
#
# Regras:
#   - Opções com valor exigem valor não vazio que não comece com "--" e não
#     podem se repetir.
#   - --help/-h imprime a ajuda em stdout e encerra com 0, sem relatório.
#   - Só no final, com argumentos válidos, o relatório é habilitado.
# -----------------------------------------------------------------------------
parse_arguments() {
    local option
    while (( $# )); do
        option=$1
        case "$option" in
            --help|-h) report_enabled=0; usage; exit 0 ;;
            --from|--to)
                if (( $# < 2 )) || [[ -z $2 || $2 == --* ]]; then
                    argument_error "Missing value for %s." "$option"
                fi
                [[ -z ${option_seen[$option]+present} ]] ||
                    argument_error "Repeated option: %s." "$option"
                option_seen["$option"]=1
                case "$option" in
                    --from) from=${2%/} ;;
                    --to) to=$2 ;;
                esac
                shift 2
                ;;
            *) argument_error "Unknown argument: %q." "$option" ;;
        esac
    done
    report_enabled=1
}

# -----------------------------------------------------------------------------
# Função: require_dependencies
#
# Descrição:
#   Verifica se os comandos usados estão disponíveis. Encerra com código 2 se
#   algum faltar.
# -----------------------------------------------------------------------------
require_dependencies() {
    local command_name
    for command_name in databricks find jq mkdir mktemp mv rm sort stat; do
        command -v "$command_name" >/dev/null 2>&1 ||
            fatal 2 "Required command not found: %s." "$command_name"
    done
}

# -----------------------------------------------------------------------------
# Função: list_rows
#
# Descrição:
#   Lista um diretório remoto com "databricks fs ls -o json" e valida o JSON
#   antes de usá-lo: deve ser um array de objetos com "name" (string não vazia),
#   "is_directory" (booleano, se presente) e "size" (número, se presente). Uma
#   resposta estruturalmente incompatível é erro, nunca uma origem vazia; "[]" é
#   uma origem vazia válida. COR-01: saída vazia ou apenas espaços não é
#   listagem válida; exige exatamente um documento JSON do tipo array.
#   Imprime uma linha por entrada, em TSV do jq:
#   "d|f<TAB>tamanho<TAB>nome", com escapes que decode_tsv desfaz.
#
# Argumentos:
#   $1 - Caminho remoto.
#
# Retorno:
#   0 - Listagem válida. 1 - Falha da CLI ou JSON incompatível (com log ERROR).
# -----------------------------------------------------------------------------
list_rows() {
    local listing
    listing=$(databricks fs ls -o json "$1" </dev/null) || return 1

    # COR-01: a CLI pode terminar com status 0 sem emitir um documento JSON.
    # Rejeita respostas vazias ou compostas apenas por espaços em branco,
    # evitando confundir ausência de resposta com uma origem legitimamente vazia.
    if [[ ! $listing =~ [^[:space:]] ]]; then
        log ERROR "Empty JSON listing for %q." "$1"
        return 1
    fi

    # COR-01: -s reúne os documentos JSON para verificar sua quantidade.
    # Exige exatamente um documento do tipo array; [] continua válido.
    # Valida os tipos e campos de cada entrada antes de gerar o TSV.
    jq -r -s '
        def kind($v; $types): ($v | type) as $t | $types | index($t) != null;

        if length != 1 then
            error("expected exactly one JSON document")
        elif (.[0] | type) != "array" then
            error("expected a JSON array")
        else
            .[0]
        end
        | .[]
        | if type == "object"
            and kind(.name; ["string"]) and (.name | length > 0)
            and kind(.is_directory; ["boolean", "null"])
            and kind(.size; ["number", "null"])
          then [(if .is_directory then "d" else "f" end), (.size // 0), .name] | @tsv
          else error("entry without a valid name, is_directory or size")
          end' <<< "$listing" || {
        log ERROR "Unexpected JSON listing for %q." "$1"
        return 1
    }
}

# -----------------------------------------------------------------------------
# Função: decode_tsv
#
# Descrição:
#   Desfaz os escapes do "@tsv" do jq (\\, \t, \n e \r) em um campo, para que o
#   nome remoto coincida byte a byte com o nome local lido por find.
#
# Argumentos:
#   $1 - Campo TSV.
#
# Saída:
#   O valor decodificado; a função não acrescenta quebra de linha.
#   COR-02: o projeto não oferece suporte a nomes com tabulação ou quebra
#   de linha. A substituição de comando nas chamadas pode remover LF final;
#   a restrição de nomes é documentada, mas não validada pelo script.
# -----------------------------------------------------------------------------
decode_tsv() {
    local rest=$1 out=""
    while [[ $rest == *\\* ]]; do
        out+=${rest%%\\*}
        rest=${rest#*\\}
        case ${rest:0:1} in
            t) out+=$'\t' ;;
            n) out+=$'\n' ;;
            r) out+=$'\r' ;;
            \\) out+=\\ ;;
        esac
        rest=${rest:1}
    done
    printf '%s' "$out$rest"
}

# -----------------------------------------------------------------------------
# Função: list_source
#
# Descrição:
#   Lista o diretório de origem com "databricks fs ls -o json", preenche o array
#   records com os nomes (sem barra final) e, por nome, source_kind ("d" ou "f")
#   e source_size (tamanho em bytes; relevante para arquivos).
#
# Retorno:
#   0 - Listagem concluída. 1 - Falha ao listar a origem ou JSON inesperado.
# -----------------------------------------------------------------------------
list_source() {
    local rows kind size name
    records=() source_kind=() source_size=()
    rows=$(list_rows "$from") || return 1
    while IFS=$'\t' read -r kind size name; do
        [[ -n $kind ]] || continue
        # COR-02: pressupõe nomes sem tabulações ou quebras de linha,
        # conforme a restrição documentada para os arquivos deste projeto.
        name=$(decode_tsv "$name")
        name=${name%/}
        records+=("$name")
        source_kind["$name"]=$kind
        source_size["$name"]=$size
    done <<< "$rows"
}

# -----------------------------------------------------------------------------
# Função: remote_inventory
#
# Descrição:
#   Percorre recursivamente um diretório da origem e acrescenta ao array
#   inventory uma linha por entrada: "d<TAB>caminho_relativo" para diretórios e
#   "f<TAB>caminho_relativo<TAB>tamanho" para arquivos.
#
# Argumentos:
#   $1 - Caminho remoto.  $2 - Prefixo relativo (vazio na raiz).
#
# Retorno:
#   0 - Percurso concluído. 1 - Falha ao listar algum diretório.
# -----------------------------------------------------------------------------
remote_inventory() {
    local remote=$1 prefix=$2 rows kind size name
    rows=$(list_rows "$remote") || return 1
    while IFS=$'\t' read -r kind size name; do
        [[ -n $kind ]] || continue
        # COR-02: pressupõe nomes sem tabulações ou quebras de linha,
        # conforme a restrição documentada para os arquivos deste projeto.
        name=$(decode_tsv "$name")
        name=${name%/}
        if [[ $kind == d ]]; then
            inventory+=("d"$'\t'"$prefix$name")
            remote_inventory "$remote/$name" "$prefix$name/" || return 1
        else
            inventory+=("f"$'\t'"$prefix$name"$'\t'"$size")
        fi
    done <<< "$rows"
}

# -----------------------------------------------------------------------------
# Função: verify_copy
#
# Descrição:
#   Valida o item copiado para o estágio antes da publicação. Um arquivo deve
#   ter exatamente o tamanho listado na origem (e não ser vazio). Um diretório
#   deve ter o mesmo inventário da origem: mesmos caminhos relativos, tipos e
#   tamanhos de arquivo, o que detecta arquivos ausentes, a mais, vazios ou
#   truncados mesmo quando a quantidade de entradas coincide. Se a origem
#   mudar durante a cópia, a divergência também impede a publicação.
#
# Argumentos:
#   $1 - Nome do item.  $2 - Caminho do item copiado no estágio.
#
# Retorno:
#   0 - Cópia consistente. 1 - Cópia vazia, divergente ou origem ilegível.
# -----------------------------------------------------------------------------
verify_copy() {
    local name=$1 copied=$2 expected actual
    local -a inventory=()
    if [[ ${source_kind[$name]} == f ]]; then
        [[ -f $copied && ! -L $copied ]] || { log ERROR "Copy produced no regular file: %q." "$name"; return 1; }
        actual=$(stat -c %s -- "$copied") || return 1
        if (( actual == 0 || actual != source_size[$name] )); then
            log ERROR "File size mismatch for %q: source %s, copy %s." "$name" "${source_size[$name]}" "$actual"
            return 1
        fi
        return 0
    fi
    [[ -d $copied && ! -L $copied ]] || { log ERROR "Copy produced no directory: %q." "$name"; return 1; }
    remote_inventory "$from/$name" "" || { log ERROR "Cannot inventory the source: %q." "$name"; return 1; }
    expected=$(printf '%s\n' "${inventory[@]}" | sort) || return 1
    actual=$(find "$copied" -mindepth 1 \
        \( -type d -printf 'd\t%P\n' \) -o \( -type f -printf 'f\t%P\t%s\n' \) \
        -o \( -printf 'o\t%P\n' \) | sort) || return 1
    if (( ${#inventory[@]} == 0 )) || [[ $expected != "$actual" ]]; then
        log ERROR "Copy does not match the source inventory (paths or sizes differ, or empty): %q." "$name"
        return 1
    fi
}

# -----------------------------------------------------------------------------
# Função: copy_item
#
# Descrição:
#   Copia um item da origem para o destino. A cópia vai para um estágio
#   exclusivo (mktemp -d no destino), é validada por verify_copy e publicada
#   com "mv -nT", que nunca substitui nem aninha dentro de um destino
#   existente. Se o destino surgir durante a cópia, ele é preservado e o item
#   conta como ignorado.
#
# Argumentos:
#   $1 - Nome do item (relativo à origem e ao destino).
#
# Retorno:
#   0 - Copiado ou já existente (ignorado). 1 - Falha na cópia.
# -----------------------------------------------------------------------------
copy_item() {
    local name=$1 target="$to/$1" stage source
    if [[ -e $target ]]; then
        log INFO "Skipped (already exists): %q." "$name"
        files_skipped=$((files_skipped + 1))
        return 0
    fi
    if ! stage=$(mktemp -d -- "$to/.partial.XXXXXX"); then
        error "Cannot create a staging directory for: %q." "$name"
        return 1
    fi
    temp_path=$stage
    source="$from/$name"
    [[ ${source_kind[$name]} == f ]] || source+=/
    log INFO "Copying: %q." "$name"
    if databricks fs cp -r "$source" "$stage/$name" </dev/null \
        && verify_copy "$name" "$stage/$name" \
        && mv -nT -- "$stage/$name" "$target"; then
        if [[ -e $stage/$name || -L $stage/$name ]]; then
            log WARNING "Destination appeared during the copy; preserved and not overwritten: %q." "$name"
            files_skipped=$((files_skipped + 1))
        else
            files_copied=$((files_copied + 1))
        fi
        rm -rf -- "$stage"
        temp_path=""
    else
        rm -rf -- "$stage"
        temp_path=""
        error "Copy failed: %q." "$name"
        return 1
    fi
}

# -----------------------------------------------------------------------------
# Função: main
#
# Descrição:
#   Orquestra: parse_arguments, require_dependencies, criação do destino,
#   list_source e copy_item para cada Parquet listado.
#
# Status final (final_status):
#   SUCCESS          - Sem falhas.
#   PARTIAL_SUCCESS  - Há falhas, mas ao menos um item foi copiado ou já existia.
#   FAILED           - Demais casos.
#
# Retorno:
#   0 se failures é 0; 1 caso contrário.
# -----------------------------------------------------------------------------
main() {
    local name matched=0
    parse_arguments "$@"
    log INFO "Starting Databricks copy from %q to %q." "$from" "$to"
    require_dependencies
    mkdir -p -- "$to" || fatal 1 "Cannot create destination directory: %q." "$to"
    log INFO "Listing %q." "$from"
    list_source || fatal 1 "Cannot list the source: %q." "$from"
    for name in "${records[@]}"; do
        [[ $name == *.parquet ]] || continue
        matched=$((matched + 1))
        copy_item "$name" || true
    done
    (( matched > 0 )) || log WARNING "No .parquet item found in %q." "$from"
    if (( failures == 0 )); then
        final_status=SUCCESS
    elif (( files_copied + files_skipped > 0 )); then
        final_status=PARTIAL_SUCCESS
    else
        final_status=FAILED
    fi
    (( failures == 0 ))
}

main "$@"
exit "$?"
