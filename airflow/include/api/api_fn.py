

import requests
from pydantic import ValidationError
from airflow.exceptions import AirflowException
from typing import Any, TypedDict



def get_api_data(url, headers=None, params=None, timeout=120):
    """Call an API and return the JSON data, or None if the request fails."""
    try:
        response = requests.get(url, headers=headers, params=params, timeout=timeout)
        response.raise_for_status()  # raises HTTPError for 4xx and 5xx
        return response.json()

    except requests.exceptions.HTTPError as e:
        raise AirflowException(f"HTTP error: {e}") from e
    except requests.exceptions.ConnectionError:
        raise AirflowException("Connection failed. Please check your network or URL.") from e
    except requests.exceptions.Timeout:
        raise AirflowException("Request timed out.") from e
    except requests.exceptions.RequestException as e:
        raise AirflowException(f"Other error: {e}") from e





class ApiValidationResult(TypedDict):
    valid_count: int
    invalid_count: int
    valid_list: list[dict[str, Any]]
    invalid_list: list[dict[str, Any]]



def validate_api_data(model, data) -> ApiValidationResult:
    valid_list, invalid_list = [], []
    valid_count, invalid_count = 0, 0

    for row in data:
        try:
            item = model.model_validate(row)
            valid_list.append(row)
            valid_count += 1
        
        except ValidationError as e:
            print(e)
            invalid_list.append(row)
            invalid_count += 1

    return {
        "valid_count": valid_count,
        "invalid_count": invalid_count,
        "valid_list": valid_list,
        "invalid_list": invalid_list,
    }
