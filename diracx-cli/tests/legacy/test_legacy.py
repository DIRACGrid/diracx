from __future__ import annotations

from importlib.metadata import EntryPoint
from pathlib import Path

import yaml
from typer.testing import CliRunner

from diracx.cli import app
from diracx.core import extensions
from diracx.core.extensions import DiracEntryPoint

runner = CliRunner()

file_path = Path(__file__).parent


def test_generate_helm_values(tmp_path, monkeypatch):
    output_file = tmp_path / "values.yaml"

    # The DBs come from entry points, and diracx-db is not installed in the
    # diracx-cli test environment: declare the ones this test relies on
    sql_db_entry_points = [
        EntryPoint(name, f"diracx.db.sql:{name}", DiracEntryPoint.SQL_DB)
        for name in ("AuthDB", "JobDB", "TransformationDB")
    ]
    select_from_extension = extensions.select_from_extension

    def fake_select_from_extension(*, group, name=None):
        if group == DiracEntryPoint.SQL_DB:
            return sql_db_entry_points
        return select_from_extension(group=group, name=name)

    monkeypatch.setattr(extensions, "select_from_extension", fake_select_from_extension)

    result = runner.invoke(
        app,
        [
            "internal",
            "legacy",
            "generate-helm-values",
            "--public-cfg",
            str(file_path / "cs_sync" / "integration_test.cfg"),
            "--secret-cfg",
            str(file_path / "cs_sync" / "integration_test_secret.cfg"),
            "--output-file",
            str(output_file),
        ],
    )
    assert result.exit_code == 0
    assert output_file.is_file()

    values = yaml.safe_load(output_file.read_text())
    assert isinstance(values, dict)

    # The chart names these databases from internalName: they must never take
    # the name of DIRAC's database
    sql_dbs = values["diracx"]["sqlDbs"]["dbs"]
    assert sql_dbs["AuthDB"]["internalName"] == "DiracXAuthDB"
    assert sql_dbs["TransformationDB"]["internalName"] == "DiracXTransformationDB"
    # Other databases keep DIRAC's name
    assert "internalName" not in sql_dbs["JobDB"]
