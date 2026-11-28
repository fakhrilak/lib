# Nama File: lib/test2Group.py
# Subworkflow: test2

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def test2Group(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'test2'."""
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

        # Shell Execute Task: shell-a5b8
        bash_cmd_shell_a5b8 = f"""
    cd {DAG_DIR}/shell_a5b8 || exit 1
    bash ./test2.sh
    """
        shell_a5b8 = BashOperator(
            task_id='shell_a5b8',
            bash_command=bash_cmd_shell_a5b8,
        )

        Start >> shell_a5b8
        shell_a5b8 >> End

    return tg
