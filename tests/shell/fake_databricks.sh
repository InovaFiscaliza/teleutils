#!/usr/bin/env bash

# Databricks CLI simulado sobre o sistema de arquivos local, apenas para os
# testes. Suporta "fs ls -o json DIR" e "fs cp -r ORIGEM DESTINO".
#
# As variáveis FAKE_* injetam falhas na cópia do item cujo caminho termina
# com o valor informado:
#
# FAKE_DROP remove a entrada part-1 após a cópia (menos entradas);
# FAKE_TRUNC trunca part-0 (ou o arquivo) para 1 byte, mantendo as entradas;
# FAKE_RACE cria RACE_TARGET como diretório com "dado" durante a cópia;
# FAKE_FILE_RACE cria RACE_TARGET como arquivo durante a cópia;
# FAKE_FAIL copia e termina com status 1;
# FAKE_LS_JSON substitui a resposta de "fs ls" pelo JSON informado.

# CORREÇÃO TST-01:
# Propaga falhas de qualquer comando de um pipeline, inclusive find.
set -o pipefail

if [[ $2 == ls ]]; then
    [[ -z ${FAKE_LS_JSON+x} ]] || {
        printf '%s\n' "$FAKE_LS_JSON"
        exit
    }

    find "$5" -mindepth 1 -maxdepth 1 -printf '%f\t%y\t%s\n' |
        jq -R -s 'split("\n")[:-1] | map(split("\t"))
            | map({name:.[0], is_directory:(.[1]=="d"), size:(.[2]|tonumber)})'

    exit
fi

src=${4%/}
dst=$5

# CORREÇÃO TST-01:
# Interrompe a simulação se a cópia falhar, preservando o código de erro.
# Impede que as operações seguintes ocultem uma falha real do cp.
cp -r "$src" "$dst" || exit $?

match() {
    [[ -n ${1:-} && $src == *"$1" ]]
}

if match "${FAKE_DROP:-}"; then
    rm -f "$dst"/part-1
fi

if match "${FAKE_TRUNC:-}"; then
    if [[ -d $dst ]]; then
        printf x > "$dst/part-0"
    else
        printf x > "$dst"
    fi
fi

if match "${FAKE_RACE:-}"; then
    mkdir -p "$RACE_TARGET"
    printf terceiro > "$RACE_TARGET/dado"
fi

if match "${FAKE_FILE_RACE:-}"; then
    printf terceiro > "$RACE_TARGET"
fi

if match "${FAKE_FAIL:-}"; then
    exit 1
fi
