from textwrap import dedent
from typing import cast

import pytest
import sqlalchemy
from pytest import FixtureRequest
from sqlalchemy.engine import Engine, create_engine, create_mock_engine
from sqlalchemy.orm import clear_mappers, configure_mappers
from sqlalchemy.schema import MetaData


@pytest.fixture
def sqlalchemy_version(request: FixtureRequest) -> None:
    installed = tuple(map(int, sqlalchemy.__version__.split(".")[:2]))
    if installed != request.param:
        pytest.skip(f"Requires SQLAlchemy {request.param}; installed {installed}")


@pytest.fixture
def engine(request: FixtureRequest) -> Engine:
    dialect = getattr(request, "param", None)
    if dialect == "postgresql":
        return create_engine("postgresql+psycopg:///testdb")
    elif dialect == "mysql":
        return create_engine("mysql+mysqlconnector://testdb")
    elif dialect == "mssql":
        # A mock engine, as the tests have no SQL Server driver to create a real one
        return cast(Engine, create_mock_engine("mssql://", None))
    else:
        return create_engine("sqlite:///:memory:")


@pytest.fixture
def metadata() -> MetaData:
    return MetaData()


def validate_code(generated_code: str, expected_code: str) -> None:
    expected_code = dedent(expected_code)
    assert generated_code == expected_code
    try:
        exec(generated_code, {})  # noqa: S102
        configure_mappers()
    finally:
        clear_mappers()
