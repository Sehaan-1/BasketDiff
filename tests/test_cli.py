import re

import pytest

from basketdiff.cli import main

_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def test_approve_requires_a_uuid_run_id() -> None:
    with pytest.raises(SystemExit) as error:
        main(["approve", "--run-id", "not-a-uuid"])
    assert error.value.code == 2


def test_operator_command_help_is_available(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        main(["approve", "--help"])
    assert error.value.code == 0
    help_text = _ANSI_ESCAPE.sub("", capsys.readouterr().out)
    assert "--run-id" in help_text
