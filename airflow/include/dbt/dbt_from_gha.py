
import requests
import os
from dotenv import load_dotenv
load_dotenv()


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



def dbt_build(dbt_command: str):

    payload = {
        "ref": "dev",
        "inputs": {
            "dbt_command": dbt_command
        }
    }

    response = requests.post(
        GITHUB_URL,
        headers=GITHUB_HEADERS,
        json=payload,  #type:ignore
        timeout=30
    )

    response.raise_for_status()