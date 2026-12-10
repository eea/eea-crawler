from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from tenacity import retry, wait_exponential, stop_after_attempt

from lib.airflow_api import get_api_session


@retry(wait=wait_exponential(), stop=stop_after_attempt(5))
def trigger_dag_with_retry(trigger_dag_id, item, pool_name=None):
    base_url, session = get_api_session()
    delay = 2000
    execution_date = datetime.now(timezone.utc) + timedelta(microseconds=delay)
    run_id = f"manual__{execution_date.isoformat()}"

    payload = {
        "dag_run_id": run_id,
        "logical_date": execution_date.isoformat(),
        "conf": {"item": item},
    }
    resp = session.post(
        f"{base_url}/api/v2/dags/{quote(trigger_dag_id, safe='')}/dagRuns",
        json=payload,
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def trigger_dag(trigger_dag_id, item, pool_name=None, session=None):
    return trigger_dag_with_retry(trigger_dag_id, item, pool_name)
