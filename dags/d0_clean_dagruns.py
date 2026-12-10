from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from airflow.decorators import dag, task
from lib.airflow_api import get_api_session


def clean_dag(base_url, session, dag_id, size, older_than=2, dag_state="success"):
    older_than_date = (datetime.now(timezone.utc) - timedelta(days=older_than)).isoformat()
    while True:
        resp = session.get(
            f"{base_url}/api/v2/dags/{quote(dag_id, safe='')}/dagRuns",
            params={
                "limit": size,
                "state": [dag_state],
                "start_date_lte": older_than_date,
            },
            timeout=30,
        )
        if resp.status_code == 404:
            print(f"DAG {dag_id} not found, skipping.")
            break
        resp.raise_for_status()
        dag_runs = resp.json().get("dag_runs", [])
        if not dag_runs:
            break

        for run in dag_runs:
            run_id = run["dag_run_id"]
            del_resp = session.delete(
                f"{base_url}/api/v2/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}",
                timeout=30,
            )
            if del_resp.status_code not in (200, 204, 404):
                del_resp.raise_for_status()
        print(f"Deleted {len(dag_runs)} {dag_state} runs for {dag_id}")


@task
def clean_dagruns(older_than, dag_states):
    base_url, session = get_api_session()
    dag_ids = [
        "d0_sync_global_search",
        "d0_sync_global_search_quick",
        "d0_sync_sdi",
        "d0_update_obligations",
        "d0_update_themetaxonomy",
        "d1_sync",
        "d2_crawl_site",
        "d3_crawl_fetch_for_id",
        "d5_prepare_doc_for_searchui",
    ]
    for dag_state in dag_states:
        for dag_id in dag_ids:
            clean_dag(base_url, session, dag_id, 100, older_than, dag_state)


default_args = {"owner": "airflow"}


@dag(
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    description="maintenance",
    tags=["maintenance"],
    catchup=False,
    schedule="0 2 * * *",
)
def d0_clean_dagruns(older_than=1, dag_states=["success", "failed"]):
    clean_dagruns(older_than, dag_states)


update_clean_dagruns_dag = d0_clean_dagruns()
