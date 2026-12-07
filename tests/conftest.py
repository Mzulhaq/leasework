import pytest

from leasework.store import Database


@pytest.fixture
def db(tmp_path):
    database = Database(tmp_path / "jobs.db")
    database.initialize()
    return database
