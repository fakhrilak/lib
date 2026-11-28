"""
Reusable Airflow TaskGroup Library - Migrated from Oozie Subworkflow
Subworkflow: DEV SPS ERP INV
Generated: 2026-11-28T04:22:30.760730
"""

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python_operator import PythonOperator
from spshiveall_dev import spshiveall_dev_group

PARAM_SPEC = {}


def dev_sps_erp_inv_group(group_id='DEV_SPS_ERP_INV', params=None, dag=None):
    """TaskGroup hasil migrasi subworkflow 'DEV SPS ERP INV'."""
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

        # Subworkflow Library TaskGroup untuk node 'subworkflow-d43e' (lib/spshiveall_dev.py)
        subworkflow_d43e = spshiveall_dev_group(
            group_id='subworkflow_d43e',
            params={'THREADNUMBER': _sub('4'), 'SPSTYPE': _sub('BK'), 'RUNKEY': _sub('ERP_INV')},
            dag=dag,
        )

        # Subworkflow Library TaskGroup untuk node 'subworkflow-39d5' (lib/spshiveall_dev.py)
        subworkflow_39d5 = spshiveall_dev_group(
            group_id='subworkflow_39d5',
            params={'THREADNUMBER': _sub('4'), 'SPSTYPE': _sub('LINK'), 'RUNKEY': _sub('ERP_INV')},
            dag=dag,
        )

        # fork-widget: fork-2eaa
        fork_2eaa = EmptyOperator(
            task_id='fork_2eaa',
            dag=dag,
        )

        # join-widget: join-d819
        join_d819 = EmptyOperator(
            task_id='join_d819',
            dag=dag,
        )

        # Subworkflow Library TaskGroup untuk node 'subworkflow-4f4a' (lib/spshiveall_dev.py)
        subworkflow_4f4a = spshiveall_dev_group(
            group_id='subworkflow_4f4a',
            params={'THREADNUMBER': _sub('4'), 'SPSTYPE': _sub('CTX'), 'RUNKEY': _sub('ERP_INV')},
            dag=dag,
        )

        # Subworkflow Library TaskGroup untuk node 'subworkflow-e0e8' (lib/spshiveall_dev.py)
        subworkflow_e0e8 = spshiveall_dev_group(
            group_id='subworkflow_e0e8',
            params={'THREADNUMBER': _sub('4'), 'SPSTYPE': _sub('REF'), 'RUNKEY': _sub('ERP_INV')},
            dag=dag,
        )

        # Subworkflow Library TaskGroup untuk node 'subworkflow-ba98' (lib/spshiveall_dev.py)
        subworkflow_ba98 = spshiveall_dev_group(
            group_id='subworkflow_ba98',
            params={'THREADNUMBER': _sub('4'), 'SPSTYPE': _sub('PIT'), 'RUNKEY': _sub('ERP_INV')},
            dag=dag,
        )

        # ================= DEPENDENCIES =================
        Start >> fork_2eaa
        subworkflow_d43e >> join_d819
        subworkflow_39d5 >> join_d819
        fork_2eaa >> subworkflow_d43e
        fork_2eaa >> subworkflow_39d5
        fork_2eaa >> subworkflow_4f4a
        fork_2eaa >> subworkflow_e0e8
        join_d819 >> subworkflow_ba98
        subworkflow_4f4a >> join_d819
        subworkflow_e0e8 >> join_d819
        subworkflow_ba98 >> End

    return tg
