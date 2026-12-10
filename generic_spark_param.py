# Nama File: lib/genericSparkParamGroup.py
# Subworkflow: generic-spark-param

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PARAM_SPEC = {'genericSparkParamGroup': {'ARG1': {'default': '', 'help': 'Parameter ${ARG1}'}, 'ARG2': {'default': '', 'help': 'Parameter ${ARG2}'}, 'ARG3': {'default': '', 'help': 'Parameter ${ARG3}'}}}


def genericSparkParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'generic-spark-param'."""
    default_params = {'ARG1': '', 'ARG2': '', 'ARG3': ''}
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

        # Shell Execute Task: shell-e124
        bash_cmd_shell_e124 = f"cd {DAG_DIR}/generic_spark_param__shell_e124 || exit 1\n" + _sub("""
bash ./pyspark3-using-shell.sh "${ARG1}" "${ARG2}" "${ARG3}"
""")
        shell_e124 = BashOperator(
            task_id='shell_e124',
            bash_command=bash_cmd_shell_e124,
        )

        Start >> shell_e124
        shell_e124 >> End

    return tg
