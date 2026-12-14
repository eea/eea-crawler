from airflow.models.pool import Pool
from airflow.models import BaseOperator


class CreatePoolOperator(BaseOperator):
    # its pool blue, get it?
    ui_color = "#b8e9ee"
    template_fields = ["name", "slots"]

    # @apply_defaults
    def __init__(self, name, slots, description="", *args, **kwargs):
        super(CreatePoolOperator, self).__init__(*args, **kwargs)
        self.description = description
        self.slots = slots
        self.name = name

    def execute(self, context):
        pool = Pool.get_pool(self.name)
        if pool:
            self.log.info(f"Pool exists: {pool}")
        else:
            pool = Pool.create_or_update_pool(
                name=self.name,
                slots=self.slots,
                description=self.description,
                include_deferred=False,
            )
            self.log.info(f"Created pool: {pool}")

        return self.name
