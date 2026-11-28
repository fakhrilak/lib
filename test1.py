# Nama File: lib/test1Group.py
# Subworkflow: test1

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def test1Group(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'test1'."""
    default_params = {}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Shell Execute Task: shell-454b
        bash_cmd_shell_454b = f"""
    cd {DAG_DIR}/shell_454b || exit 1
    bash ./test.sh
    """
        shell_454b = BashOperator(
            task_id='shell_454b',
            bash_command=bash_cmd_shell_454b,
        )

        Start >> shell_454b
        shell_454b >> End

    return tg
