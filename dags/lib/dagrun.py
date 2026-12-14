from datetime import timedelta
from tenacity import retry, wait_exponential, stop_after_attempt

from airflow.utils.session import provide_session
from airflow.utils import timezone
from airflow.utils.cli import get_dags
from airflow.models import DagRun
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType, DagRunTriggeredByType


def _trigger_dag(dag_id, run_id, conf, execution_date):
    dag = get_dags(None, dag_id)[0]
    return dag.create_dagrun(
        run_id=run_id,
        logical_date=None,
        run_after=execution_date,
        conf=conf,
        run_type=DagRunType.MANUAL,
        triggered_by=DagRunTriggeredByType.OPERATOR,
        triggering_user_name="airflow",
        state=DagRunState.QUEUED,
    )


@retry(wait=wait_exponential(), stop=stop_after_attempt(5))
def trigger_dag_with_retry(trigger_dag_id, item, pool_name, session):
    delay = 2000
    execution_date = timezone.utcnow() + timedelta(microseconds=delay)
    run_id = DagRun.generate_run_id(run_type=DagRunType.MANUAL, run_after=execution_date)

    dag_run = _trigger_dag(
        dag_id=trigger_dag_id,
        run_id=run_id,
        conf={"item": item},
        execution_date=execution_date,
    )

    tis = dag_run.get_task_instances(session=session)
    for ti in tis:
        ti.pool = pool_name
        session.add(ti)
        print(f"ti: {ti}")


@provide_session
def trigger_dag(trigger_dag_id, item, pool_name, session):
    return trigger_dag_with_retry(trigger_dag_id, item, pool_name, session)
