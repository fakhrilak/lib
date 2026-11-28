"""
Reusable Airflow TaskGroup Library - Migrated from Oozie Subworkflow
Subworkflow: Generic Statistik Create Table
Generated: 2026-11-28T08:12:09.952895
"""

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python_operator import PythonOperator

PARAM_SPEC = {'generic_statistik_create_table_group': {'MODE': {'default': '', 'help': 'Parameter Oozie ${MODE}'}, 'SOURCE_TABLE': {'default': '', 'help': 'Parameter Oozie ${SOURCE_TABLE}'}, 'TARGET_SCHEMA': {'default': '', 'help': 'Parameter Oozie ${TARGET_SCHEMA}'}}}


def generic_statistik_create_table_group(group_id='Generic_Statistik_Create_Table', params=None, dag=None):
    """TaskGroup hasil migrasi subworkflow 'Generic Statistik Create Table'."""
    default_params = {'MODE': '', 'SOURCE_TABLE': '', 'TARGET_SCHEMA': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id, default_args={"params": p}) as tg:
        # ================= TASK DEFINITIONS =================

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
            dag=dag,
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
            dag=dag,
        )

        # Shell Execute Task: shell-9200
        bash_cmd_shell_9200 = f"cd {DAG_DIR}/shell_9200 || exit 1\n" + """
bash ./hive2hive_statistik_create_table_dev.sh "{{ (dag_run.conf or {}).get('SOURCE_TABLE', params.SOURCE_TABLE) }}" "{{ (dag_run.conf or {}).get('TARGET_SCHEMA', params.TARGET_SCHEMA) }}" "{{ (dag_run.conf or {}).get('MODE', params.MODE) }}"
"""
        shell_9200 = BashOperator(
            task_id='shell_9200',
            bash_command=bash_cmd_shell_9200,
            dag=dag,
        )

        # ================= DEPENDENCIES =================
        Start >> shell_9200
        shell_9200 >> End

    return tg
