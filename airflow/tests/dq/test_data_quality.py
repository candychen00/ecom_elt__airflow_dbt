
import pytest
from include.dq import data_quality


@pytest.fixture
def sample_all_unique():
    return [
        {"id": 1},
        {"id": 2},
        {"id": 3},
    ]


@pytest.fixture
def sample_non_unique():
    return [
        {"id": 1},
        {"id": 1},
    ]



def test_column_all_unique(sample_all_unique):

    result = data_quality.is_column_unique("id", sample_all_unique)

    assert result == True



def test_column_non_unique(sample_non_unique):

    result = data_quality.is_column_unique("id", sample_non_unique)

    assert result == False