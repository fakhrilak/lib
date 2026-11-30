# Nama File: lib/genericImpalaShellGroup.py
# Subworkflow: GENERIC-Impala-shell

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def genericImpalaShellGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'GENERIC-Impala-shell'."""
    default_params = {}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    impala_env = {
        "impala_host": "{{ (dag_run.conf or {}).get('impala_host', '') }}",
        "impala_port": "{{ (dag_run.conf or {}).get('impala_port', '28000') }}",
        "impala_schema": "{{ (dag_run.conf or {}).get('impala_schema', 'default') }}",
        "impala_user": "{{ (dag_run.conf or {}).get('impala_user', '') }}",
        "impala_password": "{{ (dag_run.conf or {}).get('impala_password', '') }}",
        "impala_truststore_password": "{{ (dag_run.conf or {}).get('impala_truststore_password', 'changeit') }}",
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

        # Impala Task via Beeline untuk node 'shell-7d80'
        shell_7d80 = BashOperator(
            task_id='shell_7d80',
            env=impala_env,
            append_env=True,
            bash_command='set -u\nIMPALA_HOST="${impala_host:?impala_host belum diset di dag_run.conf / env}"\nIMPALA_PORT="${impala_port:-28000}"\nIMPALA_SCHEMA="${impala_schema:-default}"\nIMPALA_USER="${impala_user:?impala_user belum diset di dag_run.conf / env}"\nIMPALA_PASS="${impala_password:?impala_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-GENERIC-Impala-shell}"\nTRUSTSTORE_PATH="${impala_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${impala_truststore_password:-changeit}"\nIMPALA_JAR="${impala_jdbc_jar:-{DAG_DIR}/ImpalaJDBC41.jar}"\nexport HIVE_AUX_JARS_PATH="${IMPALA_JAR}"\nexport HADOOP_CLASSPATH="${IMPALA_JAR}:${HADOOP_CLASSPATH:-}"\nJDBC_URI="jdbc:impala://${IMPALA_HOST}:${IMPALA_PORT}/${IMPALA_SCHEMA};sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS};AuthMech=3;transportMode=http;httpPath=cliservice;ssl=1;SocketTimeout=0"\nSQL_FILE="/tmp/shell_7d80_$$.sql"\ncat <<\'EOF_SQL\' > "$SQL_FILE"\n{SQL_CONTENT}\nEOF_SQL\nbeeline --isolation=TRANSACTION_READ_UNCOMMITTED \\\n  -d com.cloudera.impala.jdbc.Driver \\\n  -u "$JDBC_URI" \\\n  -n "$IMPALA_USER" \\\n  -p "$IMPALA_PASS" \\\n  -f "$SQL_FILE"\nRC=$?\nrm -f "$SQL_FILE"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/GENERIC-Impala-shell')).replace('{SQL_CONTENT}', _sub("""
show tables;
""")),
        )

        Start >> shell_7d80
        shell_7d80 >> End

    return tg
