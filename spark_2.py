# Nama File: lib/spark2Group.py
# Subworkflow: SPARK-2

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

PARAM_SPEC = {'spark2Group': {'PARAM1': {'default': '', 'help': 'Parameter ${PARAM1}'}, 'PARAM2': {'default': '', 'help': 'Parameter ${PARAM2}'}, 'PARAM3': {'default': '', 'help': 'Parameter ${PARAM3}'}}}


def spark2Group(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'SPARK-2'."""
    default_params = {'PARAM1': '', 'PARAM2': '', 'PARAM3': ''}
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

        # Spark Task untuk node 'spark-a044'
        spark_a044 = CDEJobRunOperator(
            job_name='spark_a044-spark-job',
            task_id='spark_a044',
            overrides={'spark': {'args': [_sub('${PARAM1}'), _sub('${PARAM2}'), _sub('${PARAM3}')]}},
        )

        Start >> spark_a044
        spark_a044 >> End

    return tg
