# Nama File: lib/test_job1_manual.py
# Converted from Job: test-job1-manual

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from lvl_2_param import lvl2ParamGroup

PARAM_SPEC = {'testJob1ManualGroup': {}}

def testJob1ManualGroup(group_id, params=None):
    """Reusable TaskGroup converted from job 'test-job1-manual'."""
    default_params = {}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id) as tg:
        start = EmptyOperator(task_id='start')
        end = EmptyOperator(task_id='end')
        test = lvl2ParamGroup(group_id='test')

        start >> test
        test >> end

    return tg
