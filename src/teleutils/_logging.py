"""Infraestrutura de logging compartilhada do pacote teleutils.

Fornece utilitários usados pelos extratores, transformadores e pelo loader para
registrar a execução de suas operações, sem configurar o logging da aplicação.

Principais componentes:
    - ``format_source_file_for_log``: descreve a entrada (caminho, lista de
      caminhos ou DataFrame) de forma segura para mensagens de log.
    - ``log_operation``: decorator que registra início, sucesso, duração e
      falha de um método.

Notes:
    Ao ser importado, o módulo registra um ``NullHandler`` no logger
    ``teleutils``. Handlers, formatadores e níveis são responsabilidade da
    aplicação consumidora.

Example:
    >>> format_source_file_for_log(["/dados/a.parquet", "/dados/b.parquet"])
    "'/dados/a.parquet' (2 caminhos)"
"""

from __future__ import annotations

import logging
from functools import wraps
from inspect import signature
from time import perf_counter
from typing import Any, Callable, TypeVar, cast, overload

# Convenção para bibliotecas: NullHandler no pacote raiz.
# Evita o aviso "No handlers could be found" quando o consumidor
# não configura logging. A configuração real (handlers, formatters,
# níveis) é responsabilidade da aplicação, não da biblioteca.
logging.getLogger("teleutils").addHandler(logging.NullHandler())


Method = TypeVar("Method", bound=Callable[..., Any])


def _first_line(message: str) -> str:
    """Retorna a primeira linha de ``message`` ou ``""`` se não houver linhas.

    Usada por ``log_operation`` para registrar a mensagem de uma exceção em
    uma única linha quando ``show_traceback`` não está habilitado.
    """
    lines = message.splitlines()
    return lines[0] if lines else ""


def format_source_file_for_log(source_file: object) -> str:
    """Descreve a entrada para log, sem validar ou modificar os caminhos.

    Listas são resumidas pelo primeiro elemento e pela quantidade de caminhos.
    Listas vazias são representadas sem acesso ao primeiro elemento. A
    representação por ``repr`` torna caracteres de controle visíveis.

    Args:
        source_file: Caminho, lista de caminhos ou DataFrame de entrada.

    Returns:
        Texto para log. Para outros tipos (inclusive DataFrame), apenas o nome
        do tipo entre ``<>``; o plano não é inspecionado.
    """
    if isinstance(source_file, list):
        count = len(source_file)
        first_path = repr(source_file[0]) if source_file else "[]"
        label = "caminho" if count == 1 else "caminhos"
        return f"{first_path} ({count} {label})"
    if isinstance(source_file, str):
        return repr(source_file)
    # Não importar Spark nem inspecionar o plano ao descrever uma entrada.
    return f"<{type(source_file).__name__}>"


@overload
def log_operation(method: Method, *, none_is_incomplete: bool = False) -> Method: ...


@overload
def log_operation(*, none_is_incomplete: bool) -> Callable[[Method], Method]: ...


def log_operation(
    method: Method | None = None, *, none_is_incomplete: bool = False
) -> Method | Callable[[Method], Method]:
    """Registra início, sucesso, duração e falhas de extração, transformação e carga.

    Usa o logger do módulo que implementa o método e seu nome qualificado.
    Não valida a entrada nem configura níveis ou handlers da aplicação.
    Por padrão, exceções são registradas pelo tipo e primeira linha, sem
    traceback. Instâncias com ``show_traceback=True`` registram a mensagem
    completa e o traceback. Exceções são relançadas intactas.
    A duração mede a execução do método, sem materializar ações Spark adicionais.

    Args:
        method: Método de instância cujo primeiro argumento após ``self`` é a
            entrada: caminho, pasta, lista de caminhos ou DataFrame. Fica
            ``None`` quando o decorator é usado com parênteses, como em
            ``@log_operation(none_is_incomplete=True)``.
        none_is_incomplete: Se verdadeiro, um retorno ``None`` não gera log de
            sucesso. O método decorado deve registrar o motivo da interrupção.

    Returns:
        Wrapper que repassa os argumentos e o resultado sem alteração. Se
        ``method`` for ``None``, retorna o decorator que aplica
        ``log_operation`` com o ``none_is_incomplete`` informado.

    Notes:
        O método decorado deve declarar ao menos um parâmetro além de
        ``self``: o nome desse parâmetro é lido da assinatura no momento da
        decoração (``IndexError`` se não houver).

        A entrada para o log é o primeiro argumento após ``self``, informado
        por posição ou pelo nome declarado no método. Se esse argumento não for
        informado, ele é descrito no log como ``<NoneType>``. Para métodos
        chamados ``extract_dataframe``, a mensagem de sucesso informa apenas que
        o plano foi preparado, sem persistência. Somente ``Exception`` é
        registrada; interrupções como ``KeyboardInterrupt`` não passam pelo
        log de falha.
    """

    if method is None:

        def decorate(target: Method) -> Method:
            """Aplica ``log_operation`` ao método, preservando ``none_is_incomplete``."""
            return log_operation(target, none_is_incomplete=none_is_incomplete)

        return decorate

    target = method
    source_parameter = tuple(signature(target).parameters)[1]

    @wraps(target)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        """Executa o método original registrando início, sucesso ou falha.

        A entrada descrita no log é ``args[0]`` ou, sem argumentos
        posicionais, o argumento nomeado com o nome do primeiro parâmetro após
        ``self``. A exceção levantada é registrada em nível ``ERROR`` e
        relançada; o resultado do método é retornado sem alteração.
        """
        source = args[0] if args else kwargs.get(source_parameter)
        source_file_log = format_source_file_for_log(source)
        logger = logging.getLogger(target.__module__)
        operation = target.__qualname__
        logger.info("Iniciando operação [%s]: %s", operation, source_file_log)
        started_at = perf_counter()
        try:
            result = target(self, *args, **kwargs)
        except Exception as error:
            show_traceback = getattr(self, "show_traceback", False)
            logger.error(
                "Falha na operação [%s]: %s (duração: %.3f s); %s: %s",
                operation,
                source_file_log,
                perf_counter() - started_at,
                type(error).__name__,
                str(error) if show_traceback else _first_line(str(error)),
                exc_info=True if show_traceback else None,
            )
            raise
        if none_is_incomplete and result is None:
            return result
        success_message = (
            "Plano [%s] preparado, sem persistência: %s (preparação/validação: %.3f s)"
            if target.__name__ == "extract_dataframe"
            else "Operação [%s] concluída com sucesso: %s (duração: %.3f s)"
        )
        logger.info(
            success_message,
            operation,
            source_file_log,
            perf_counter() - started_at,
        )
        return result

    return cast(Method, wrapper)
