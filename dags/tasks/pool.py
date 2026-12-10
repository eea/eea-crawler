from airflow.models import BaseOperator
from lib.pool import create_pool


class CreatePoolOperator(BaseOperator):
    # its pool blue, get it?
    ui_color = "#b8e9ee"
    template_fields = ["name", "slots"]

    def __init__(self, name, slots, description="", *args, **kwargs):
        super(CreatePoolOperator, self).__init__(*args, **kwargs)
        self.description = description
        self.slots = slots
        self.name = name

    def execute(self, context):
        pool = create_pool(
            name=self.name, slots=self.slots, description=self.description
        )
        self.log.info("Pool ready: %s", pool)
        return self.name
