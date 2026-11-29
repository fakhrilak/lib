# Nama File: lib/testSpsJavaGroup.py
# Subworkflow: TEST-SPS.java

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def testSpsJavaGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'TEST-SPS.java'."""
    default_params = {}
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

        # Java Execute Task: java-a162
        bash_cmd_java_a162 = f"cd {DAG_DIR}/java_a162 || exit 1\n" + _sub("""
java -cp "./*" HelloWorld "{{ (dag_run.conf or {}).get('PARAM1', params.PARAM1) }}" "{{ (dag_run.conf or {}).get('PARAM2', params.PARAM2) }}" "{{ (dag_run.conf or {}).get('PARAM3', params.PARAM3) }}"
""")
        java_a162 = BashOperator(
            task_id='java_a162',
            bash_command=bash_cmd_java_a162,
        )

        Start >> java_a162
        java_a162 >> End

    return tg
