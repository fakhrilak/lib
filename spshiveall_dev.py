"""
Reusable Airflow TaskGroup Library - Migrated from Oozie Subworkflow
Subworkflow: SPSHiveAll_Dev
Generated: 2026-11-28T04:27:55.398222
"""

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python_operator import PythonOperator

PARAM_SPEC = {}


def spshiveall_dev_group(group_id='SPSHiveAll_Dev', params=None, dag=None):
    """TaskGroup hasil migrasi subworkflow 'SPSHiveAll_Dev'."""
    default_params = {}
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

        # Java Execute Task: java-6105
        bash_cmd_java_6105 = f"cd {DAG_DIR}/java_6105 || exit 1\n" + _sub("""
java -cp "./*" SPSHive "{{ (dag_run.conf or {}).get('THREADNUMBER', params.THREADNUMBER) }}" "{{ (dag_run.conf or {}).get('SPSTYPE', params.SPSTYPE) }}" "{{ (dag_run.conf or {}).get('RUNKEY', params.RUNKEY) }}"
""")
        java_6105 = BashOperator(
            task_id='java_6105',
            bash_command=bash_cmd_java_6105,
            dag=dag,
        )

        # ================= DEPENDENCIES =================
        Start >> java_6105
        java_6105 >> End

    return tg
