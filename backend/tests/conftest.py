import pytest


@pytest.fixture(autouse=True)
def offline_application(monkeypatch):
    monkeypatch.setenv("CONTEST_AUTH_REQUIRED", "0")
    monkeypatch.delenv("CONTEST_MYSQL_HOST", raising=False)
