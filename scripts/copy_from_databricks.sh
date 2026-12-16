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
#   Bash 4.4 ou superior, Databricks CLI ("databricks") autenticado e as
#   ferramentas GNU find, mkdir, mktemp, mv e rm. O destino deve estar em
#   sistema de arquivos local (o "mv -n" depende de rename sem substituição).
#
# Regras principais:
#   - Alvo local: DESTINO/nome.parquet.
#   - Itens de destino existentes nunca são sobrescritos nem verificados; a
#     execução é idempotente.
#   - Cada item é copiado para um estágio exclusivo ".partial.XXXXXX" (criado
#     com "mktemp -d" no destino; execuções simultâneas nunca compartilham
#     estágio) e validado: um diretório não pode estar vazio e deve ter o
#     mesmo número de entradas de primeiro nível da origem; um arquivo não
#     pode estar vazio. Só então é publicado com "mv -nT" (rename atômico, sem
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
declare -A option_seen=()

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
    for command_name in databricks find mkdir mktemp mv rm; do
        command -v "$command_name" >/dev/null 2>&1 ||
            fatal 2 "Required command not found: %s." "$command_name"
    done
}

# -----------------------------------------------------------------------------
# Função: list_source
#
# Descrição:
#   Lista o diretório de origem com "databricks fs ls" e preenche o array
#   records com um nome por linha, sem CR nem barra final.
#
# Retorno:
#   0 - Listagem concluída. 1 - Falha ao listar a origem.
# -----------------------------------------------------------------------------
list_source() {
    local listing line
    records=()
    listing=$(databricks fs ls "$from") || return 1
    while IFS= read -r line; do
        line=${line%$'\r'}
        records+=("${line%/}")
    done <<< "$listing"
}

# -----------------------------------------------------------------------------
# Função: verify_copy
#
# Descrição:
#   Valida o item copiado para o estágio antes da publicação. Um diretório não
#   pode estar vazio e deve ter o mesmo número de entradas de primeiro nível
#   que a origem ("databricks fs ls"); um arquivo não pode estar vazio. Detecta
#   cópias vazias ou truncadas que o CLI tenha reportado como bem-sucedidas.
#
# Argumentos:
#   $1 - Nome do item.  $2 - Caminho do item copiado no estágio.
#
# Retorno:
#   0 - Cópia consistente. 1 - Cópia vazia, inconsistente ou origem ilegível.
# -----------------------------------------------------------------------------
verify_copy() {
    local name=$1 copied=$2 listing line remote_count=0
    local -a entries=()
    if [[ -d $copied ]]; then
        mapfile -d '' -t entries < <(find "$copied" -mindepth 1 -maxdepth 1 -print0)
        listing=$(databricks fs ls "$from/$name" </dev/null) || return 1
        while IFS= read -r line; do
            line=${line%$'\r'}
            [[ -z $line ]] || remote_count=$((remote_count + 1))
        done <<< "$listing"
        (( ${#entries[@]} > 0 && ${#entries[@]} == remote_count )) || {
            log ERROR "Entry count mismatch for %q: source %s, copy %s." \
                "$name" "$remote_count" "${#entries[@]}"
            return 1
        }
    elif [[ -f $copied ]]; then
        [[ -s $copied ]] || { log ERROR "Copied file is empty: %q." "$name"; return 1; }
    else
        log ERROR "Copy produced no file or directory: %q." "$name"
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
    local name=$1 target="$to/$1" stage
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
    log INFO "Copying: %q." "$name"
    if databricks fs cp -r "$from/$name/" "$stage/$name" </dev/null \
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
