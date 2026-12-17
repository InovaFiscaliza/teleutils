#!/usr/bin/env bats

setup() {
    REPOSITORY=$(cd "$BATS_TEST_DIRNAME/../.." && pwd)
    SCRIPT="$REPOSITORY/scripts/copy_from_databricks.sh"
    SRC="$BATS_TEST_TMPDIR/src"
    DEST="$BATS_TEST_TMPDIR/dest"
    FAKE_BIN="$BATS_TEST_TMPDIR/bin"
    mkdir -p "$SRC/a.parquet" "$SRC/b.parquet" "$FAKE_BIN"
    printf parquet-valido > "$SRC/a.parquet/part-0"
    printf 2 > "$SRC/a.parquet/part-1"
    printf 3 > "$SRC/b.parquet/part-0"
    mkdir "$SRC/b.parquet/sub"
    printf 4 > "$SRC/b.parquet/sub/part-9"
    printf ignored > "$SRC/notes.txt"
    cp "$BATS_TEST_DIRNAME/fake_databricks.sh" "$FAKE_BIN/databricks"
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
    rm -r "$SRC/b.parquet"
    FAKE_FILE_RACE=a.parquet RACE_TARGET="$DEST/a.parquet" run copy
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
    [[ $output == *"does not match the source inventory"* ]]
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

function truncated_file_with_same_entry_count_is_not_published { # @test
    FAKE_TRUNC=a.parquet run copy
    [[ $status == 1 ]]
    assert_report status PARTIAL_SUCCESS
    assert_report files_copied 1
    [[ ! -e "$DEST/a.parquet" ]]
    [[ $output == *"does not match the source inventory"* ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function truncated_nested_file_is_not_published { # @test
    printf '%s\n' 123456 > "$SRC/b.parquet/sub/part-9"
    printf '%s\n' '#!/usr/bin/env bash' \
        "$BATS_TEST_DIRNAME/fake_databricks.sh \"\$@\" || exit \$?" \
        '[[ $2 != cp ]] || { [[ ! -f $5/sub/part-9 ]] || printf x > "$5/sub/part-9"; }' \
        > "$FAKE_BIN/databricks"
    run copy
    [[ $status == 1 ]]
    [[ ! -e "$DEST/b.parquet" ]]
    [[ -d "$DEST/a.parquet" ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function nested_dataset_is_copied_whole { # @test
    run copy
    [[ $status == 0 ]]
    [[ $(< "$DEST/b.parquet/sub/part-9") == 4 ]]
}

function single_file_item_is_copied_and_truncation_detected { # @test
    rm -r "$SRC/a.parquet" "$SRC/b.parquet"
    printf 'conteudo-parquet' > "$SRC/c.parquet"
    run copy
    [[ $status == 0 ]]
    [[ $(< "$DEST/c.parquet") == conteudo-parquet ]]
    rm -r "$DEST/c.parquet"
    FAKE_TRUNC=c.parquet run copy
    [[ $status == 1 ]]
    assert_report status FAILED
    [[ ! -e "$DEST/c.parquet" ]]
    [[ $output == *"File size mismatch"* ]]
    [[ -z $(find "$DEST" -name '.partial*') ]]
}

function empty_json_listing_is_a_successful_empty_source { # @test
    FAKE_LS_JSON='[]' run copy
    [[ $status == 0 ]]
    assert_report status SUCCESS
    assert_report files_copied 0
    [[ $output == *"No .parquet item found"* ]]
}

function listing_entry_without_name_is_an_error { # @test
    FAKE_LS_JSON='[{"path":"dbfs:/x/a.parquet","is_directory":true,"size":0}]' run copy
    [[ $status != 0 ]]
    assert_report status FAILED
    [[ $output == *"Unexpected JSON listing"* ]]
    [[ $output != *"No .parquet item found"* ]]
}

function non_array_listing_is_an_error { # @test
    FAKE_LS_JSON='{"name":"a.parquet"}' run copy
    [[ $status != 0 ]]
    assert_report status FAILED
    [[ $output == *"Unexpected JSON listing"* ]]
}

function name_with_backslash_is_inventoried_consistently { # @test
    printf 5 > "$SRC/b.parquet/sub/x\\y"
    run copy
    [[ $status == 0 ]]
    assert_report status SUCCESS
    assert_report files_copied 2
    [[ $(< "$DEST/b.parquet/sub/x\\y") == 5 ]]
}
