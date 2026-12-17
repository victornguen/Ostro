"""Empty tasks that only note when they began, for the load test."""

import os
import time
from datetime import datetime

from airflow.sdk import DAG, BaseOperator


class Empty(BaseOperator):
    def execute(self, context):
        line = f"{context['run_id']} {self.task_id} {time.time() * 1000}\n"
        with open(os.environ["STARTS"], "a") as file:
            file.write(line)


with DAG("load", schedule=None, start_date=datetime(2026, 1, 1)):
    gate = Empty(task_id="gate")
    gate >> [Empty(task_id=f"empty_{number}") for number in range(50)]
