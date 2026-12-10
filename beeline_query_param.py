# Nama File: lib/beelineQueryParamGroup.py
# Subworkflow: beeline-query-param

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PARAM_SPEC = {'beelineQueryParamGroup': {'QUERY': {'default': '', 'help': 'Parameter ${QUERY}'}}}


def beelineQueryParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'beeline-query-param'."""
    default_params = {'QUERY': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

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

        # Hive Task via Beeline untuk node 'shell-80b9'
        shell_80b9 = BashOperator(
            task_id='shell_80b9',
            env=beeline_env,
            append_env=True,
            bash_command='set -u\nHS2_HOST="${beeline_host:?beeline_host belum diset di dag_run.conf / env}"\nHS2_PORT="${beeline_port:-10001}"\nHS2_SCHEMA="${beeline_schema:-default}"\nHS2_USER="${beeline_user:?beeline_user belum diset di dag_run.conf / env}"\nHS2_PASS="${beeline_password:?beeline_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-beeline-query-param}"\nTRUSTSTORE_PATH="${beeline_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${beeline_truststore_password:-changeit}"\nJDBC_URI="jdbc:hive2://${HS2_HOST}:${HS2_PORT}/${HS2_SCHEMA};transportMode=http;httpPath=cliservice;ssl=true;sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS}"\nHQL_PARAM=$(cat <<\'EOF_HQL_PARAM\'\n{HQL_PARAM}\nEOF_HQL_PARAM\n)\nif [ -z "$(printf \'%s\' "$HQL_PARAM" | tr -d \'[:space:]\')" ]; then echo "Error: Parameter HQL / SQL kosong!" >&2; exit 1; fi\nHQL_FILE=""\nCLEANUP_HQL=""\nif [ -f "$HQL_PARAM" ]; then HQL_FILE="$HQL_PARAM"; else\n  HQL_BASE="$(basename -- "$HQL_PARAM" 2>/dev/null || true)"\n  if [ -n "$HQL_BASE" ] && [ -f "{DAG_DIR}/beeline_query_param__shell_80b9/${HQL_BASE}" ]; then HQL_FILE="{DAG_DIR}/beeline_query_param__shell_80b9/${HQL_BASE}";\n  elif [ -n "$HQL_BASE" ] && [ -f "{DAG_DIR}/${HQL_BASE}" ]; then HQL_FILE="{DAG_DIR}/${HQL_BASE}"; fi\nfi\nif [ -z "$HQL_FILE" ]; then\n  HQL_FILE="/tmp/shell_80b9_$$.hql"\n  printf \'%s\\n\' "$HQL_PARAM" > "$HQL_FILE"\n  CLEANUP_HQL="$HQL_FILE"\nfi\nbeeline -u "$JDBC_URI" -n "$HS2_USER" -p "$HS2_PASS" -f "$HQL_FILE"\nRC=$?\n[ -n "$CLEANUP_HQL" ] && rm -f "$CLEANUP_HQL"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/beeline-query-param')).replace('{HQL_PARAM}', _sub('${QUERY}')),
        )

        Start >> shell_80b9
        shell_80b9 >> End

    return tg
