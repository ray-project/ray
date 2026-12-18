import builtins
import sys
from unittest import mock

import pytest

from ray._private.arrow_serialization import _register_custom_datasets_serializers


@pytest.mark.parametrize(
    "error,expect_warning",
    [
        pytest.param(
            ModuleNotFoundError("No module named 'pyarrow'", name="pyarrow"),
            False,
            id="missing",
        ),
        pytest.param(
            ModuleNotFoundError("No module named 'numpy'", name="numpy"),
            True,
            id="missing_dependency",
        ),
        pytest.param(
            ImportError("numpy._core.multiarray failed to import"),
            True,
            id="broken",
        ),
    ],
)
def test_arrow_serializers_skipped_when_pyarrow_cannot_be_imported(
    monkeypatch, caplog, propagate_logs, error, expect_warning
):
    real_import = builtins.__import__

    def import_without_pyarrow(name, *args, **kwargs):
        if name == "pyarrow":
            raise error
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", import_without_pyarrow)
    serialization_context = mock.MagicMock()

    _register_custom_datasets_serializers(serialization_context)

    serialization_context._register_cloudpickle_serializer.assert_not_called()
    serialization_context._register_cloudpickle_reducer.assert_not_called()
    assert (
        "pyarrow is installed but failed to import" in caplog.text
    ) == expect_warning


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
