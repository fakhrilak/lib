# Nama File: lib/genericSparkParamGroup.py
# Subworkflow: generic-spark-param

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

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

        # Spark Task untuk node 'shell-e124'
        shell_e124 = CDEJobRunOperator(
            job_name='shell_e124-spark-job',
            task_id='shell_e124',
            overrides={'spark': {'args': [_sub('${ARG1}'), _sub('${ARG2}'), _sub('${ARG3}')]}},
        )

        Start >> shell_e124
        shell_e124 >> End

    return tg
