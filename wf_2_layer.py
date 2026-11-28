# Nama File: lib/wf2LayerGroup.py
# Subworkflow: 2-layer

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from test1 import test1Group
from test2 import test2Group


def wf2LayerGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow '2-layer'."""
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

        subworkflow_e942 = test1Group(group_id='subworkflow_e942')

        subworkflow_da01 = test2Group(group_id='subworkflow_da01')

        # fork-widget: fork-b44c
        fork_b44c = EmptyOperator(
            task_id='fork_b44c',
        )

        # join-widget: join-3f3f
        join_3f3f = EmptyOperator(
            task_id='join_3f3f',
        )

        Start >> fork_b44c
        subworkflow_e942 >> join_3f3f
        subworkflow_da01 >> join_3f3f
        fork_b44c >> subworkflow_e942
        fork_b44c >> subworkflow_da01
        join_3f3f >> End

    return tg
