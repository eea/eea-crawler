from datetime import timedelta

from airflow.utils import timezone


def days_ago(days: int):
    return timezone.utcnow() - timedelta(days=days)
