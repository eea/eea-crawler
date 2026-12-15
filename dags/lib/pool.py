from urllib.parse import quote, urlparse

from airflow.decorators import task

from lib.airflow_api import get_api_session
from lib.debug import pretty_id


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


def get_pool(name):
    base_url, session = get_api_session()
    resp = session.get(f"{base_url}/api/v2/pools/{quote(name, safe='')}", timeout=30)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.json()


def create_pool(name, slots, description=""):
    existing = get_pool(name=name)
    if existing:
        print(f"Pool exists: {existing}")
        return existing

    base_url, session = get_api_session()
    resp = session.post(
        f"{base_url}/api/v2/pools",
        json={"name": name, "slots": int(slots), "description": description},
        timeout=30,
    )
    if resp.status_code == 409:
        pool = get_pool(name=name)
        print(f"Pool exists: {pool}")
        return pool
    resp.raise_for_status()
    pool = resp.json()
    print(f"Created pool: {pool}")
    return pool
