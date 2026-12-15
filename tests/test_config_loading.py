import json
from pathlib import Path

import pytest

from teleutils.core.orchestrators import load_etl_configs


def test_load_example_configuration():
    path = Path(__file__).resolve().parents[1] / "examples/configs_etl_local.json"
    configs = load_etl_configs(str(path))
    assert configs
    assert all("output_file_prefix" in config for config in configs)


def test_load_local_configuration(tmp_path):
    configs = [{"output_file_prefix": "claro"}, {"output_file_prefix": "tim"}]
    path = tmp_path / "etl.json"
    path.write_text(json.dumps(configs), encoding="utf-8")

    assert load_etl_configs(str(path)) == configs


@pytest.mark.parametrize(
    "content, error, message",
    [
        ("not json", json.JSONDecodeError, "Expecting value"),
        ('{"output_file_prefix": "a"}', TypeError, "lista"),
        ("[{}, null]", TypeError, "índice 1"),
        (
            '[{"output_file_prefix": "a"}, {"output_file_prefix": "a"}]',
            ValueError,
            r"output_file_prefix.*\[0, 1\]",
        ),
    ],
)
def test_invalid_local_configuration_is_rejected(tmp_path, content, error, message):
    path = tmp_path / "etl.json"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(error, match=message):
        load_etl_configs(str(path))


@pytest.mark.parametrize(
    "path",
    [
        "relative.json",
        "file:///data/etl.json",
        "s3a://bucket/config/etl.json",
    ],
)
def test_invalid_paths_are_rejected(path):
    with pytest.raises(ValueError, match="path"):
        load_etl_configs(path)


def test_missing_local_file_is_reported(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_etl_configs(str(tmp_path / "missing.json"))


def test_invalid_path_type_is_rejected():
    with pytest.raises(TypeError, match="path"):
        load_etl_configs(None)
