
import requests
import os
from dotenv import load_dotenv
load_dotenv


GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")

GITHUB_URL = (
    "https://api.github.com/repos/"
    "candychen00/ecom_elt__airflow_dbt/"
    "actions/workflows/dbt.yml/dispatches"
)

GITHUB_HEADERS = {
    "Accept": "application/vnd.github+json",
    "Authorization": f"Bearer {GITHUB_TOKEN}",
}



def dbt_build(dbt_command: str, batch_id: str | None = None):

    payload = {
        "ref": "main",
        "inputs": {
            "dbt_command": dbt_command,
            "batch_id": batch_id
        }
    }

    response = requests.post(
        GITHUB_URL,
        headers=GITHUB_HEADERS,
        json=payload,  #type:ignore
        timeout=30
    )

    response.raise_for_status()