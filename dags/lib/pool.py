from urllib.parse import urlparse
from airflow.decorators import task

from lib.debug import pretty_id
from airflow.models.pool import Pool
from airflow.models import BaseOperator


@task
def url_to_pool(url: str, prefix: str = "default"):
    return simple_url_to_pool(url, prefix)


def simple_url_to_pool(url: str, prefix: str = "default"):
    return "p-{}-{}".format(prefix, pretty_id(urlparse(url).hostname))[:49]


@task
def val_to_pool(val: str, prefix: str = "default"):
    return simple_val_to_pool(val, prefix)


def simple_val_to_pool(val: str, prefix: str = "default"):
    return "p-{}-{}".format(prefix, val)[:49]


def create_pool(name, slots, description=""):
    pool = Pool.get_pool(name)
    if pool:
        print(f"Pool exists: {pool}")
    else:
        pool = Pool.create_or_update_pool(
            name=name,
            slots=slots,
            description=description,
            include_deferred=False,
        )
        print(f"Created pool: {pool}")
