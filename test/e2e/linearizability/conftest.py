import pytest

from .support import build_history_checker


@pytest.fixture(scope="session")
def history_checker(tmp_path_factory):
    return build_history_checker(tmp_path_factory)
