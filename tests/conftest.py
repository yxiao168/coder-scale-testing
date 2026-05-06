import pytest


@pytest.fixture
def tmp_out_dir(tmp_path):
    """Per-test output directory; pytest cleans it up automatically."""
    out = tmp_path / "out"
    out.mkdir()
    return out
