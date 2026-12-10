import datetime
from typing import Dict, List, Optional, Union

from airflow.models import BaseOperator
from airflow.utils.state import State
from lib.dagrun import trigger_dag


class BulkTriggerDagRunOperator(BaseOperator):
    """Triggers a DAG run for each item in ``items`` via the Airflow 3 REST API."""

    template_fields = (
        "trigger_dag_id",
        "execution_date",
        "items",
        "custom_pool",
    )
    template_fields_renderers = {"conf": "py"}
    ui_color = "#ffefeb"

    def __init__(
        self,
        *,
        items: list,
        custom_pool: Optional[str] = "",
        trigger_dag_id: str,
        conf: Optional[Dict] = None,
        execution_date: Optional[Union[str, datetime.datetime]] = None,
        reset_dag_run: bool = False,
        wait_for_completion: bool = False,
        poke_interval: int = 60,
        allowed_states: Optional[List] = None,
        failed_states: Optional[List] = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.items = items
        self.custom_pool = custom_pool
        self.trigger_dag_id = trigger_dag_id
        self.reset_dag_run = reset_dag_run
        self.wait_for_completion = wait_for_completion
        self.poke_interval = poke_interval
        self.allowed_states = allowed_states or [State.SUCCESS]
        self.failed_states = failed_states or [State.FAILED]

        if not isinstance(
            execution_date, (str, datetime.datetime, type(None))
        ):
            raise TypeError(
                "Expected str or datetime.datetime type for execution_date."
                "Got {}".format(type(execution_date))
            )

        self.execution_date: Optional[datetime.datetime] = execution_date

    def execute(self, context: Dict):
        for item in self.items:
            dag_run = trigger_dag(
                trigger_dag_id=self.trigger_dag_id,
                item=item,
                pool_name=self.custom_pool,
            )
            self.log.info("Triggered dag_run: %s", dag_run.get("dag_run_id"))
