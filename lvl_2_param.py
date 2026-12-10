# Nama File: lib/lvl2ParamGroup.py
# Subworkflow: LVL-2-PARAM

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from generic_impala_shell import genericImpalaShellGroup
from generic_spark_param import genericSparkParamGroup
from test_sps_java import testSpsJavaGroup


def lvl2ParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'LVL-2-PARAM'."""
    default_params = {}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))
    print("hello world")
    beeline_env = {
        "beeline_host": "{{ (dag_run.conf or {}).get('beeline_host', '') }}",
        "beeline_port": "{{ (dag_run.conf or {}).get('beeline_port', '10001') }}",
        "beeline_schema": "{{ (dag_run.conf or {}).get('beeline_schema', 'default') }}",
        "beeline_user": "{{ (dag_run.conf or {}).get('beeline_user', '') }}",
        "beeline_password": "{{ (dag_run.conf or {}).get('beeline_password', '') }}",
        "beeline_truststore_password": "{{ (dag_run.conf or {}).get('beeline_truststore_password', 'changeit') }}",
    }

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Hive Task via Beeline untuk node 'hive2-9de7'
        hive2_9de7 = BashOperator(
            task_id='hive2_9de7',
            env=beeline_env,
            append_env=True,
            bash_command='set -u\nHS2_HOST="${beeline_host:?beeline_host belum diset di dag_run.conf / env}"\nHS2_PORT="${beeline_port:-10001}"\nHS2_SCHEMA="${beeline_schema:-default}"\nHS2_USER="${beeline_user:?beeline_user belum diset di dag_run.conf / env}"\nHS2_PASS="${beeline_password:?beeline_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-LVL-2-PARAM}"\nTRUSTSTORE_PATH="${beeline_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${beeline_truststore_password:-changeit}"\nJDBC_URI="jdbc:hive2://${HS2_HOST}:${HS2_PORT}/${HS2_SCHEMA};transportMode=http;httpPath=cliservice;ssl=true;sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS}"\nHQL_FILE="/tmp/hive2_9de7_$$.hql"\ncat <<\'EOF_HQL\' > "$HQL_FILE"\n{HQL_CONTENT}\nEOF_HQL\nbeeline -u "$JDBC_URI" -n "$HS2_USER" -p "$HS2_PASS" -f "$HQL_FILE"\nRC=$?\nrm -f "$HQL_FILE"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/LVL-2-PARAM')).replace('{HQL_CONTENT}', _sub("""
show databases;
""")),
        )

        params_subworkflow_2868 = {
            'PARAM1': _sub('test-ini-1'),
            'PARAM2': _sub('test-ini-2'),
            'PARAM3': _sub('test-ini-3'),
        }
        subworkflow_2868 = testSpsJavaGroup(group_id='subworkflow_2868', params=params_subworkflow_2868)

        params_subworkflow_edde = {
            'SQL': _sub('select * from sps_laporan_left'),
        }
        subworkflow_edde = genericImpalaShellGroup(group_id='subworkflow_edde', params=params_subworkflow_edde)

        # fork-widget: fork-0ce9
        fork_0ce9 = EmptyOperator(
            task_id='fork_0ce9',
        )

        # join-widget: join-540a
        join_540a = EmptyOperator(
            task_id='join_540a',
        )

        params_subworkflow_eb3e = {
            'ARG1': _sub('spark-arg-1'),
            'ARG2': _sub('spark-arg-2'),
            'ARG3': _sub('spark-arg-3'),
        }
        subworkflow_eb3e = genericSparkParamGroup(group_id='subworkflow_eb3e', params=params_subworkflow_eb3e)

        Start >> hive2_9de7
        hive2_9de7 >> fork_0ce9
        subworkflow_2868 >> join_540a
        subworkflow_edde >> join_540a
        fork_0ce9 >> subworkflow_2868
        fork_0ce9 >> subworkflow_edde
        join_540a >> subworkflow_eb3e
        subworkflow_eb3e >> End

    return tg
