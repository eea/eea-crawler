import os
import requests


def get_api_base_url():
    if os.environ.get("AIRFLOW_API_URL"):
        return os.environ["AIRFLOW_API_URL"].rstrip("/")
    exec_url = os.environ.get("AIRFLOW__CORE__EXECUTION_API_SERVER_URL", "")
    if exec_url:
        return exec_url.rstrip("/").removesuffix("/execution")
    return "http://airflow-apiserver:8080"


def get_api_session():
    base_url = get_api_base_url()
    username = os.environ.get(
        "AIRFLOW_API_USERNAME",
        os.environ.get("_AIRFLOW_WWW_USER_USERNAME", "airflow"),
    )
    password = os.environ.get(
        "AIRFLOW_API_PASSWORD",
        os.environ.get("_AIRFLOW_WWW_USER_PASSWORD", "airflow"),
    )
    resp = requests.post(
        f"{base_url}/auth/token",
        json={"username": username, "password": password},
        timeout=30,
    )
    resp.raise_for_status()
    token = resp.json()["access_token"]

    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {token}"})
    return base_url, session
