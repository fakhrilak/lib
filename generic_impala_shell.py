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
-----BEGIN CERTIFICATE-----
MIIDXzCCAkegAwIBAgIQe3+DZtaHIJdGYxr5Swx3FDANBgkqhkiG9w0BAQsFADBC
MRMwEQYKCZImiZPyLGQBGRYDemlsMRUwEwYKCZImiZPyLGQBGRYFemlsb2cxFDAS
BgNVBAMTC1pJTE9HLUFELUNBMB4XDTI2MDgwMTEwMDczNloXDTM2MDgwMTEwMTcz
NVowQjETMBEGCgmSJomT8ixkARkWA3ppbDEVMBMGCgmSJomT8ixkARkWBXppbG9n
MRQwEgYDVQQDEwtaSUxPRy1BRC1DQTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCC
AQoCggEBALFUK/oZtf+pEOUcXqMhXHl+pJaxGgyLg6KefSKo436Q6tkbMwIINV+b
b6uJ3hTbKiXPxlmZZ44F2490sAZUAxvJ3tICHHa80cvAQuNvyA1WDQs24SAOqegt
xlYrNtotWKpKgC4Ew7DQJkNsWqe7QkNetXNawS9JNpFeBGSTj7mDh/Oz95negW80
XQFM9QnU015A8XG/bBH1sM2nWvi6l3pYpIQ/GpcxoEclzJEO3Xrhs8WKsr66LNkr
l6ts8+jk5t6RdRcpJLyfmbxwadIV6Qh9zPqHQIl4B2YhJCpQPSl1IMLRslvMqnsT
TT2RkD4D0D7HSanxSP3GkD2ROMRcm+UCAwEAAaNRME8wCwYDVR0PBAQDAgGGMA8G
A1UdEwEB/wQFMAMBAf8wHQYDVR0OBBYEFKjk3hCCOcqA1goOEro8HCAd8bXWMBAG
CSsGAQQBgjcVAQQDAgEAMA0GCSqGSIb3DQEBCwUAA4IBAQBzcx06mrWEVbaAvENC
YNPEGVRT5DOcsIeeGO7OZcWdRXpAUa6oajCKq739OXRuculfUxgrh5izyRLrpqFX
HvRhwT7AzMWdGxET8RUT2TGhHUT/0KvAVvYaShPureicAd4ZFdVd7tSbCV45T5zP
etYiCCycKdejS6yWRypkmr598Kc1lWe4oUNIl/7ft35gW1TacocsyjqdfhmcFy9b
ZsOoOdM0/aXT6eYZloMkVIPyqlnvxV3idows2AuSFxUd7b3E02SZAtYAGPlQkiXN
MPRhxvWhPDlbifqUpiDoLwRRRddDbbS4/e7If4hgouCa+srjUMH1E+FrSCLSmgTK
ttgN
-----END CERTIFICATE-----
""")),
        )

        Start >> shell_7d80
        shell_7d80 >> End

    return tg
