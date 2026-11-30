# Nama File: lib/spsStatistikDevGroup.py
# Subworkflow: SPS Statistik DEV

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from spshiveall_dev import spshiveallDevGroup


def spsStatistikDevGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'SPS Statistik DEV'."""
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

        params_subworkflow_3466 = {
            'THREADNUMBER': _sub('2'),
            'SPSTYPE': _sub('BK'),
            'RUNKEY': _sub('STATISTIK'),
        }
        subworkflow_3466 = spshiveallDevGroup(group_id='subworkflow_3466', params=params_subworkflow_3466)

        params_subworkflow_229d = {
            'THREADNUMBER': _sub('2'),
            'SPSTYPE': _sub('LINK'),
            'RUNKEY': _sub('STATISTIK'),
        }
        subworkflow_229d = spshiveallDevGroup(group_id='subworkflow_229d', params=params_subworkflow_229d)

        # fork-widget: fork-c806
        fork_c806 = EmptyOperator(
            task_id='fork_c806',
        )

        # join-widget: join-479d
        join_479d = EmptyOperator(
            task_id='join_479d',
        )

        params_subworkflow_facc = {
            'THREADNUMBER': _sub('2'),
            'SPSTYPE': _sub('REF'),
            'RUNKEY': _sub('STATISTIK'),
        }
        subworkflow_facc = spshiveallDevGroup(group_id='subworkflow_facc', params=params_subworkflow_facc)

        params_subworkflow_bd31 = {
            'THREADNUMBER': _sub('2'),
            'SPSTYPE': _sub('CTX'),
            'RUNKEY': _sub('STATISTIK'),
        }
        subworkflow_bd31 = spshiveallDevGroup(group_id='subworkflow_bd31', params=params_subworkflow_bd31)

        Start >> fork_c806
        subworkflow_3466 >> join_479d
        subworkflow_229d >> join_479d
        fork_c806 >> subworkflow_3466
        fork_c806 >> subworkflow_229d
        fork_c806 >> subworkflow_facc
        fork_c806 >> subworkflow_bd31
        join_479d >> End
        subworkflow_facc >> join_479d
        subworkflow_bd31 >> join_479d

    return tg
