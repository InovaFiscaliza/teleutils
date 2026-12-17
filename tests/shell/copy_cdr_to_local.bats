#!/usr/bin/env bats

setup() {
    REPOSITORY=$(cd "$BATS_TEST_DIRNAME/../.." && pwd)
    SCRIPT="$REPOSITORY/scripts/copy_cdr_to_local.sh"
    CONFIG="$BATS_TEST_TMPDIR/config.json"
    TP="$BATS_TEST_TMPDIR/parquet"
    TEXT="$BATS_TEST_TMPDIR/text"
    OUT="$BATS_TEST_TMPDIR/out"
    export TMPDIR="$BATS_TEST_TMPDIR/scratch"
    mkdir -p "$TP/Semana110/vivo/volte" "$TEXT/Semana110/Vivo/FIXA" \
        "$TEXT/Semana110/Claro/home/u1/x/coleta/coletados/a_AXE" "$TMPDIR"
    printf parquet > "$TP/Semana110/vivo/volte/a.parquet"
    printf text > "$TEXT/Semana110/Vivo/FIXA/b.gz"
    printf hidden > "$TEXT/Semana110/Vivo/FIXA/.c.gz"
    printf axe > "$TEXT/Semana110/Claro/home/u1/x/coleta/coletados/a_AXE/d.gz"
    jq -n --arg tp "$TP" --arg text "$TEXT" '{
        local_config:{teleparser_source_folder:$tp, text_source_folder:$text},
        folder_mapping:{
            text:[
                {source_folder:"Vivo/FIXA",pattern:"*.gz",destination_folder:"vivo/stfc/fcdr"},
                {source_folder:"Claro/home/*/*/coleta/coletados/*_AXE",pattern:"*.gz",destination_folder:"claro/axe"}
            ],
            teleparser:[{source_folder:"vivo/volte",pattern:"*.parquet",destination_folder:"vivo/smp/volte"}]
        }
    }' > "$CONFIG"
}

copy() { bash "$SCRIPT" --config "$CONFIG" --week-dir Semana110 --destination "$OUT" "$@"; }
assert_report() { printf '%s\n' "$output" | grep -Fx -- "$1: $2"; }

function copies_both_categories_with_wildcards { # @test
    run copy --jobs 2
    [[ $status == 0 ]]
    assert_report status SUCCESS
    assert_report files_transferred 3
    assert_report batches_planned 3
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b.gz") == text ]]
    [[ $(< "$OUT/Semana110/claro/axe/d.gz") == axe ]]
    [[ $(< "$OUT/Semana110/vivo/smp/volte/a.parquet") == parquet ]]
    [[ ! -e "$OUT/Semana110/vivo/stfc/fcdr/.c.gz" ]]
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function dry_run_writes_nothing { # @test
    run copy --dry-run
    [[ $status == 0 ]]
    assert_report status DRY_RUN
    assert_report files_planned 3
    [[ ! -e $OUT ]]
    printf '%s\n' "$output" | grep -F "PLAN $TEXT/Semana110/Vivo/FIXA/b.gz -> $OUT/Semana110/vivo/stfc/fcdr/b.gz"
}

function second_run_is_idempotent { # @test
    copy
    run copy
    [[ $status == 0 ]]
    assert_report files_existing 3
    assert_report files_transferred 0
    assert_report batches_planned 0
}

function different_size_is_never_overwritten { # @test
    copy
    printf XXXXXXXX > "$OUT/Semana110/vivo/stfc/fcdr/b.gz"
    run copy
    [[ $status == 1 ]]
    assert_report status PARTIAL_SUCCESS
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b.gz") == XXXXXXXX ]]
}

function only_text_folder_selects_text { # @test
    run copy --text-source-folder "$TEXT"
    [[ $status == 0 ]]
    assert_report categories text
    assert_report files_transferred 2
    [[ ! -e "$OUT/Semana110/vivo/smp" ]]
}

function destination_from_local_config { # @test
    edit="$BATS_TEST_TMPDIR/config2.json"
    jq --arg d "$OUT" '.local_config += {destination:$d,jobs:1}' "$CONFIG" > "$edit"
    run bash "$SCRIPT" --config "$edit" --week-dir Semana110
    [[ $status == 0 ]]
    assert_report jobs 1
    [[ -f "$OUT/Semana110/vivo/stfc/fcdr/b.gz" ]]
}

function symlink_is_reported_and_not_followed { # @test
    ln -s /etc/hostname "$TEXT/Semana110/Vivo/FIXA/link.gz"
    run copy
    [[ $status == 1 ]]
    [[ ! -e "$OUT/Semana110/vivo/stfc/fcdr/link.gz" ]]
    [[ $output == *"Symbolic link not followed"* ]]
}

function collision_aborts_before_copy { # @test
    mkdir -p "$TEXT/Semana110/Claro/home/u2/y/coleta/coletados/b_AXE"
    printf other > "$TEXT/Semana110/Claro/home/u2/y/coleta/coletados/b_AXE/d.gz"
    run copy
    [[ $status == 1 ]]
    [[ $output == *"Destination collision"* ]]
    assert_report collisions 1
    [[ ! -e $OUT ]]
}

function unmapped_teleparser_directory_blocks_category { # @test
    mkdir -p "$TP/Semana110/foo/bar"
    run copy
    [[ $status == 1 ]]
    assert_report pending_mappings 1
    [[ ! -e "$OUT/Semana110/vivo/smp" ]]
    [[ -f "$OUT/Semana110/vivo/stfc/fcdr/b.gz" ]]
}

function rejects_destination_overlapping_source { # @test
    run bash "$SCRIPT" --config "$CONFIG" --week-dir Semana110 --destination "$TEXT"
    [[ $status == 2 ]]
    [[ $output == *"overlaps"* ]]
}

function rejects_invalid_arguments { # @test
    run bash "$SCRIPT" --config "$CONFIG" --week-dir Semana110 --destination "$OUT" --jobs 0
    [[ $status == 2 ]]
    run bash "$SCRIPT" --config "$CONFIG" --week-dir Semana110
    [[ $status == 2 ]]
    run bash "$SCRIPT" --help
    [[ $status == 0 ]]
}

function missing_teleparser_config_warns_and_copies_text { # @test
    edit="$BATS_TEST_TMPDIR/config2.json"
    jq 'del(.folder_mapping.teleparser)' "$CONFIG" > "$edit"
    run bash "$SCRIPT" --config "$edit" --week-dir Semana110 --destination "$OUT"
    [[ $status == 0 ]]
    [[ $output == *"[WARN] No folder_mapping configured for teleparser"* ]]
    assert_report categories text
    assert_report files_transferred 2
    [[ ! -e "$OUT/Semana110/vivo/smp" ]]
}

function missing_text_config_warns_and_copies_teleparser { # @test
    edit="$BATS_TEST_TMPDIR/config2.json"
    jq 'del(.local_config.text_source_folder) | .folder_mapping.text=[]' "$CONFIG" > "$edit"
    run bash "$SCRIPT" --config "$edit" --week-dir Semana110 --destination "$OUT"
    [[ $status == 0 ]]
    [[ $output == *"[WARN] No source folder configured for text"* ]]
    assert_report files_transferred 1
    [[ -f "$OUT/Semana110/vivo/smp/volte/a.parquet" ]]
}

function no_usable_category_is_an_error { # @test
    edit="$BATS_TEST_TMPDIR/config2.json"
    jq 'del(.folder_mapping)' "$CONFIG" > "$edit"
    run bash "$SCRIPT" --config "$edit" --week-dir Semana110 --destination "$OUT"
    [[ $status == 2 ]]
    [[ $output == *"No category to process"* ]]
}

fake_tools() {
    FAKE_BIN="$BATS_TEST_TMPDIR/fakebin"
    MV_LOG="$BATS_TEST_TMPDIR/mv.log"
    mkdir -p "$FAKE_BIN"
    printf '%s\n' '#!/usr/bin/env bash' \
        'stage=$4; shift 5' \
        'for f in "$@"; do printf %s "x" > "$stage/${f##*/}"; done' \
        'exit "${FAKE_CP_STATUS:-0}"' > "$FAKE_BIN/cp"
    printf '%s\n' '#!/usr/bin/env bash' \
        'printf "%s\n" "$*" >> "$MV_LOG"' \
        "exec $(command -v mv) \"\$@\"" > "$FAKE_BIN/mv"
    chmod +x "$FAKE_BIN/cp" "$FAKE_BIN/mv"
    export MV_LOG PATH="$FAKE_BIN:$PATH"
}

function failed_cp_does_not_publish_batch { # @test
    fake_tools
    FAKE_CP_STATUS=1 run copy --jobs 1
    [[ $status == 1 ]]
    assert_report status FAILED
    assert_report files_transferred 0
    [[ $output == *"not published"* ]]
    [[ ! -e $MV_LOG ]]
    [[ -z $(find "$OUT" -type f) ]]
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function wrong_size_with_zero_status_is_not_published { # @test
    fake_tools
    FAKE_CP_STATUS=0 run copy --jobs 2
    [[ $status == 1 ]]
    assert_report files_transferred 0
    [[ $output == *"unexpected size"* ]]
    [[ ! -e $MV_LOG ]]
    [[ -z $(find "$OUT" -type f) ]]
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function stale_stage_with_reused_pid_is_not_published { # @test
    stale="$OUT/Semana110/vivo/stfc/fcdr"
    run bash -c '
        mkdir -p "$1/.partial.$$.1" "$1/.partial.$$.2"
        : > "$1/.partial.$$.1/antigo.gz"
        : > "$1/.partial.$$.2/antigo2.gz"
        exec bash "$2" --config "$3" --week-dir Semana110 --destination "$4" --text-source-folder "$5" --jobs 1
    ' _ "$stale" "$SCRIPT" "$CONFIG" "$OUT" "$TEXT"
    assert_report status SUCCESS
    assert_report files_transferred 2
    [[ $(< "$stale/b.gz") == text ]]
    [[ ! -e "$stale/antigo.gz" && ! -e "$stale/antigo2.gz" ]]
    [[ $(find "$stale" -name '*.gz' -not -path '*/.partial.*' | wc -l) == 1 ]]
    [[ -e $(find "$stale" -path '*/.partial.*' -name antigo.gz) ]]
    [[ -e $(find "$stale" -path '*/.partial.*' -name antigo2.gz) ]]
}

# Cria o destino de b.gz imediatamente antes do "mv" real e registra cada "rm".
race_tools() {
    FAKE_BIN="$BATS_TEST_TMPDIR/racebin"
    RM_LOG="$BATS_TEST_TMPDIR/rm.log"
    FINAL="$OUT/Semana110/vivo/stfc/fcdr/b.gz"
    mkdir -p "$FAKE_BIN"
    printf '%s\n' '#!/usr/bin/env bash' \
        '[[ $3 != "${FINAL%/*}" ]] || printf %s "$RACE_CONTENT" > "$FINAL"' \
        "exec $(command -v mv) \"\$@\"" > "$FAKE_BIN/mv"
    printf '%s\n' '#!/usr/bin/env bash' \
        'printf "%s\n" "$*" >> "$RM_LOG"' \
        "exec $(command -v rm) \"\$@\"" > "$FAKE_BIN/rm"
    chmod +x "$FAKE_BIN/mv" "$FAKE_BIN/rm"
    export RM_LOG FINAL PATH="$FAKE_BIN:$PATH"
}

function concurrent_destination_with_other_size_is_preserved { # @test
    race_tools
    RACE_CONTENT=concorrente run copy --jobs 1
    [[ $status == 1 ]]
    assert_report status PARTIAL_SUCCESS
    assert_report files_transferred 2
    [[ $(< "$FINAL") == concorrente ]]
    [[ $output == *"Destination conflict appeared during the run"* ]]
    ! grep -F -- "$FINAL" "$RM_LOG"
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function concurrent_destination_with_same_size_counts_as_existing { # @test
    race_tools
    RACE_CONTENT=novo run copy --jobs 1
    [[ $status == 0 ]]
    assert_report status SUCCESS
    assert_report files_transferred 2
    assert_report files_existing 1
    [[ $(< "$FINAL") == novo ]]
    ! grep -F -- "$FINAL" "$RM_LOG"
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function manifest_failure_after_move_keeps_file_and_is_not_counted_as_existing { # @test
    FAKE_BIN="$BATS_TEST_TMPDIR/fakebin"
    mkdir -p "$FAKE_BIN"
    # Após o "mv" real, um diretório ocupa o lugar do manifesto do lote 1.
    printf '%s\n' '#!/usr/bin/env bash' \
        "$(command -v mv) \"\$@\" || exit \$?" \
        'for d in "$TMPDIR"/tmp.*/; do mkdir -p "$d/published.1"; done' > "$FAKE_BIN/mv"
    chmod +x "$FAKE_BIN/mv"
    PATH="$FAKE_BIN:$PATH" run copy --text-source-folder "$TEXT" --jobs 1
    [[ $status == 1 ]]
    assert_report status PARTIAL_SUCCESS
    assert_report files_existing 0
    assert_report files_unconfirmed 1
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b.gz") == text ]]
    [[ $output == *"manifest could not be written"* ]]
    [[ $output != *"batch was not published"* ]]
    [[ $output != *"Destination appeared during the run"* ]]
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function source_growing_during_copy_rejects_only_that_file { # @test
    printf extra > "$TEXT/Semana110/Vivo/FIXA/e.gz"
    FAKE_BIN="$BATS_TEST_TMPDIR/growbin"
    mkdir -p "$FAKE_BIN"
    # Após a cópia real, o arquivo e.gz do estágio fica com tamanho diferente.
    printf '%s\n' '#!/usr/bin/env bash' \
        "$(command -v cp) \"\$@\" || exit \$?" \
        'stage=$4' \
        '[[ ! -e $stage/e.gz ]] || printf mais >> "$stage/e.gz"' > "$FAKE_BIN/cp"
    chmod +x "$FAKE_BIN/cp"
    PATH="$FAKE_BIN:$PATH" run copy --text-source-folder "$TEXT" --jobs 1
    [[ $status == 1 ]]
    assert_report status PARTIAL_SUCCESS
    assert_report files_transferred 2
    assert_report files_rejected 1
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b.gz") == text ]]
    [[ ! -e "$OUT/Semana110/vivo/stfc/fcdr/e.gz" ]]
    [[ $output == *"unexpected size"* ]]
    [[ $output != *"Transfer not confirmed"* ]]
    [[ -z $(find "$OUT" -name '.partial*') ]]
}

function sighup_stops_workers_and_removes_stages { # @test
    FAKE_BIN="$BATS_TEST_TMPDIR/slowbin"
    mkdir -p "$FAKE_BIN"
    printf '%s\n' '#!/usr/bin/env bash' 'exec sleep 30' > "$FAKE_BIN/cp"
    chmod +x "$FAKE_BIN/cp"
    PATH="$FAKE_BIN:$PATH" bash "$SCRIPT" --config "$CONFIG" --week-dir Semana110 \
        --destination "$OUT" --jobs 1 > "$BATS_TEST_TMPDIR/out.log" 2>&1 &
    pid=$!
    for _ in {1..100}; do
        [[ -n $(find "$OUT" -name '.partial.*' 2>/dev/null) ]] && break
        sleep 0.1
    done
    [[ -n $(find "$OUT" -name '.partial.*') ]]
    kill -HUP "$pid"
    status=0
    wait "$pid" || status=$?
    [[ $status == 129 ]]
    [[ -z $(find "$OUT" -name '.partial*') ]]
    grep -Fx 'status: FAILED' "$BATS_TEST_TMPDIR/out.log"
}

function hidden_teleparser_directory_blocks_category { # @test
    mkdir -p "$TP/Semana110/vivo/.oculto"
    run copy
    [[ $status == 1 ]]
    assert_report pending_mappings 1
    [[ ! -e "$OUT/Semana110/vivo/smp" ]]
}

function stale_stage_is_reported_but_not_removed { # @test
    stale="$OUT/Semana110/vivo/stfc/fcdr/.partial.antigo"
    mkdir -p "$stale"
    : > "$stale/x.gz"
    touch -d '3 days ago' "$stale"
    run copy --text-source-folder "$TEXT"
    [[ $output == *"Possibly stale staging directory (not removed)"* ]]
    [[ -e $stale/x.gz ]]
}

function lost_manifest_does_not_taint_other_batches { # @test
    FAKE_BIN="$BATS_TEST_TMPDIR/lostbin"
    mkdir -p "$FAKE_BIN"
    # Lote de claro/axe: destino de terceiros com o mesmo tamanho surge antes do
    # "mv". Lote de vivo/stfc/fcdr: um diretório ocupa o lugar de seu manifesto.
    printf '%s\n' '#!/usr/bin/env bash' \
        'if [[ $3 == */claro/axe ]]; then mkdir -p "$3"; printf axe > "$3/d.gz"; fi' \
        "$(command -v mv) \"\$@\" || exit \$?" \
        'if [[ $3 == */vivo/stfc/fcdr ]]; then for d in "$TMPDIR"/tmp.*/; do mkdir -p "$d/published.1" "$d/published.2"; done; fi' \
        > "$FAKE_BIN/mv"
    chmod +x "$FAKE_BIN/mv"
    PATH="$FAKE_BIN:$PATH" run copy --text-source-folder "$TEXT" --jobs 1
    [[ $status == 1 ]]
    assert_report files_unconfirmed 1
    assert_report files_existing 1
    assert_report files_transferred 0
    [[ $(< "$OUT/Semana110/claro/axe/d.gz") == axe ]]
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b.gz") == text ]]
}

function partial_lost_marker_is_not_used_to_confirm_files { # @test
    printf text2 > "$TEXT/Semana110/Vivo/FIXA/b2.gz"
    FAKE_BIN="$BATS_TEST_TMPDIR/partialbin"
    mkdir -p "$FAKE_BIN"
    printf '%s\n' '#!/usr/bin/env bash' \
        "$(command -v mv) \"\$@\" || exit \$?" \
        'if [[ $3 == */vivo/stfc/fcdr ]]; then for d in "$TMPDIR"/tmp.*/; do mkdir -p "$d/published.1" "$d/published.2"; done; fi' \
        > "$FAKE_BIN/mv"
    chmod +x "$FAKE_BIN/mv"
    # A gravação do registro alternativo escreve só a primeira chave e falha.
    printf '%s\n' \
        'printf() {' \
        '    if [[ ${FUNCNAME[1]-} == copy_batch && $1 == "%s\0" && $# -gt 2 ]]; then' \
        '        builtin printf "$1" "$2"; return 1' \
        '    fi' \
        '    builtin printf "$@"' \
        '}' > "$BATS_TEST_TMPDIR/partial_env.sh"
    BASH_ENV="$BATS_TEST_TMPDIR/partial_env.sh" PATH="$FAKE_BIN:$PATH" \
        run copy --text-source-folder "$TEXT" --jobs 1
    [[ $status == 1 ]]
    assert_report files_unconfirmed 3
    assert_report files_existing 0
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b.gz") == text ]]
    [[ $(< "$OUT/Semana110/vivo/stfc/fcdr/b2.gz") == text2 ]]
    [[ -z $(find "$TMPDIR" -name 'lost.*' -o -name 'pending-lost.*') ]]
}
