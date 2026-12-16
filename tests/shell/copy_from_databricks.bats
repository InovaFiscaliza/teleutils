#!/usr/bin/env bats

setup() {
    REPOSITORY=$(cd "$BATS_TEST_DIRNAME/../.." && pwd)
    SCRIPT="$REPOSITORY/scripts/copy_from_databricks.sh"
    SRC="$BATS_TEST_TMPDIR/src"
    DEST="$BATS_TEST_TMPDIR/dest"
    FAKE_BIN="$BATS_TEST_TMPDIR/bin"
    mkdir -p "$SRC/a.parquet" "$SRC/b.parquet" "$FAKE_BIN"
    printf 1 > "$SRC/a.parquet/part-0"
    printf 2 > "$SRC/a.parquet/part-1"
    printf 3 > "$SRC/b.parquet/part-0"
    printf ignored > "$SRC/notes.txt"
    # Databricks CLI simulado sobre o sistema de arquivos local. Variáveis FAKE_*
    # injetam falhas: FAKE_RACE cria o destino durante a cópia, FAKE_DROP remove
    # uma entrada copiada e FAKE_FAIL falha após copiar parcialmente.
    printf '%s\n' '#!/usr/bin/env bash' \
        'if [[ $2 == ls ]]; then exec ls -1 "$3"; fi' \
        'src=${4%/}; dst=$5' \
        'cp -r "$src" "$dst"' \
        '[[ -z ${FAKE_DROP:-} || $src != *"$FAKE_DROP" ]] || rm -f "$dst"/part-1' \
        '[[ -z ${FAKE_RACE:-} || $src != *"$FAKE_RACE" ]] || { mkdir -p "$RACE_TARGET"; printf terceiro > "$RACE_TARGET/dado"; }' \
        '[[ -z ${FAKE_FAIL:-} || $src != *"$FAKE_FAIL" ]] || exit 1' > "$FAKE_BIN/databricks"
    chmod +x "$FAKE_BIN/databricks"
    export PATH="$FAKE_BIN:$PATH"
}

copy() { bash "$SCRIPT" --from "$SRC" --to "$DEST" "$@"; }
assert_report() { printf '%s\n' "$output" | grep -Fx -- "$1: $2"; }

function copies_only_parquet_items { # @test
    run copy
    [[ $status == 0 ]]
    assert_report status SUCCESS
    assert_report files_copied 2
    [[ $(< "$DEST/a.parquet/part-1") == 2 ]]
    [[ $(< "$DEST/b.parquet/part-0") == 3 ]]
    [[ ! -e "$DEST/notes.txt" ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function existing_item_is_skipped { # @test
    mkdir -p "$DEST/a.parquet"
    printf antigo > "$DEST/a.parquet/dado"
    run copy
    [[ $status == 0 ]]
    assert_report files_copied 1
    assert_report files_skipped 1
    [[ $(< "$DEST/a.parquet/dado") == antigo ]]
    [[ ! -e "$DEST/a.parquet/part-0" ]]
}

function concurrent_directory_is_not_nested_nor_counted { # @test
    FAKE_RACE=a.parquet RACE_TARGET="$DEST/a.parquet" run copy
    [[ $status == 0 ]]
    assert_report files_copied 1
    assert_report files_skipped 1
    [[ $(< "$DEST/a.parquet/dado") == terceiro ]]
    [[ -z $(find "$DEST/a.parquet" -mindepth 1 -type d) ]]
    [[ ! -e "$DEST/a.parquet/part-0" ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function concurrent_file_is_not_overwritten { # @test
    printf '%s\n' '#!/usr/bin/env bash' \
        '[[ $2 != ls ]] || exec ls -1 "$3"' \
        'cp -r "${4%/}" "$5"; printf terceiro > "$RACE_TARGET"' > "$FAKE_BIN/databricks"
    rm -r "$SRC/b.parquet"
    RACE_TARGET="$DEST/a.parquet" run copy
    [[ $status == 0 ]]
    assert_report files_skipped 1
    assert_report files_copied 0
    [[ $(< "$DEST/a.parquet") == terceiro ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function incomplete_copy_is_not_published { # @test
    FAKE_DROP=a.parquet run copy
    [[ $status == 1 ]]
    assert_report status PARTIAL_SUCCESS
    assert_report files_copied 1
    [[ ! -e "$DEST/a.parquet" ]]
    [[ -d "$DEST/b.parquet" ]]
    [[ $output == *"Entry count mismatch"* ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function failed_cli_is_not_published_and_cleans_stage { # @test
    FAKE_FAIL=a.parquet run copy
    [[ $status == 1 ]]
    [[ ! -e "$DEST/a.parquet" ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function source_without_parquet_warns { # @test
    rm -r "$SRC/a.parquet" "$SRC/b.parquet"
    run copy
    [[ $status == 0 ]]
    [[ $output == *"No .parquet item found"* ]]
}

function preexisting_stage_is_not_touched { # @test
    mkdir -p "$DEST/.partial.outro"
    printf x > "$DEST/.partial.outro/dado"
    run copy
    [[ $status == 0 ]]
    [[ -f "$DEST/.partial.outro/dado" ]]
}
