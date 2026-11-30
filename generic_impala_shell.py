# Nama File: lib/genericImpalaShellGroup.py
# Subworkflow: GENERIC-Impala-shell

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PARAM_SPEC = {'genericImpalaShellGroup': {'SQLPATH': {'default': '', 'help': 'Parameter ${SQLPATH}'}}}


def genericImpalaShellGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'GENERIC-Impala-shell'."""
    default_params = {'SQLPATH': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id, default_args={"params": p}) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Shell Execute Task: shell-7d80
        bash_cmd_shell_7d80 = f"cd {DAG_DIR}/shell_7d80 || exit 1\n" + """
bash ./generic-impala-shell.sh "{{ (dag_run.conf or {}).get('SQLPATH', params.SQLPATH) }}"
"""
        shell_7d80 = BashOperator(
            task_id='shell_7d80',
            bash_command=bash_cmd_shell_7d80,
        )

        Start >> shell_7d80
        shell_7d80 >> End

    return tg
