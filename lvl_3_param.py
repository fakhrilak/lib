# Nama File: lib/lvl_3_param.py
# Converted from Job: LVL-3-PARAM

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from lvl_2_param import lvl2ParamGroup

PARAM_SPEC = {'lvl3ParamGroup': {}}

def lvl3ParamGroup(group_id, params=None):
    """Reusable TaskGroup converted from job 'LVL-3-PARAM'."""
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

        subworkflow_7fec = lvl2ParamGroup(group_id='subworkflow_7fec', params=p)

        Start >> subworkflow_7fec
        subworkflow_7fec >> End

    return tg
