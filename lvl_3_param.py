# Nama File: lib/lvl3ParamGroup.py
# Subworkflow: LVL-3-PARAM

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from lvl_2_param import lvl2ParamGroup


def lvl3ParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'LVL-3-PARAM'."""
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

        subworkflow_7fec = lvl2ParamGroup(group_id='subworkflow_7fec')

        Start >> subworkflow_7fec
        subworkflow_7fec >> End

    return tg
