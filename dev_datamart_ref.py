"""
Reusable Airflow TaskGroup Library - Migrated from Oozie Subworkflow
Subworkflow: DEV Datamart Ref
Generated: 2026-11-28T08:09:07.115122
"""

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python_operator import PythonOperator
from generic_statistik_create_table import generic_statistik_create_table_group

PARAM_SPEC = {}


def dev_datamart_ref_group(group_id='DEV_Datamart_Ref', params=None, dag=None):
    """TaskGroup hasil migrasi subworkflow 'DEV Datamart Ref'."""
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

        # Subworkflow Library TaskGroup untuk node 'subworkflow-34fb' (lib/generic_statistik_create_table.py)
        subworkflow_34fb = generic_statistik_create_table_group(
            group_id='subworkflow_34fb',
            params={'SOURCE_TABLE': _sub('dev_integrated_ctx_statistik.lc_inflasi_ref'), 'TARGET_SCHEMA': _sub('dev_mart_statistik'), 'MODE': _sub('overwrite')},
            dag=dag,
        )

        # Subworkflow Library TaskGroup untuk node 'subworkflow-c823' (lib/generic_statistik_create_table.py)
        subworkflow_c823 = generic_statistik_create_table_group(
            group_id='subworkflow_c823',
            params={'SOURCE_TABLE': _sub('dev_integrated_ctx_statistik.lc_cadev_ref'), 'TARGET_SCHEMA': _sub('dev_mart_statistik'), 'MODE': _sub('overwrite')},
            dag=dag,
        )

        # fork-widget: fork-f064
        fork_f064 = EmptyOperator(
            task_id='fork_f064',
            dag=dag,
        )

        # join-widget: join-d6ea
        join_d6ea = EmptyOperator(
            task_id='join_d6ea',
            dag=dag,
        )

        # Subworkflow Library TaskGroup untuk node 'subworkflow-4371' (lib/generic_statistik_create_table.py)
        subworkflow_4371 = generic_statistik_create_table_group(
            group_id='subworkflow_4371',
            params={'SOURCE_TABLE': _sub('dev_integrated_ctx_statistik.lc_sbs_cb_ref'), 'TARGET_SCHEMA': _sub('dev_mart_statistik'), 'MODE': _sub('overwrite')},
            dag=dag,
        )

        # ================= DEPENDENCIES =================
        Start >> fork_f064
        subworkflow_34fb >> join_d6ea
        subworkflow_c823 >> join_d6ea
        fork_f064 >> subworkflow_34fb
        fork_f064 >> subworkflow_c823
        fork_f064 >> subworkflow_4371
        join_d6ea >> End
        subworkflow_4371 >> join_d6ea

    return tg
