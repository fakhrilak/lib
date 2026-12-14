# Nama File: lib/genericExecuteimpalashellNoparamGroup.py
# Subworkflow: Generic ExecuteImpalaShell_NOPARAM

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PARAM_SPEC = {'genericExecuteimpalashellNoparamGroup': {'QUERY_FILE': {'default': '', 'help': 'Parameter ${QUERY_FILE}'}}}

# ===== CDE Node Monitoring Callback (fail-safe: never fails job if platform is unreachable) =====
_CDE_MONITOR_DEFAULT_CONN_ID = "cde_monitoring_webhook"
_CDE_MONITOR_DEFAULT_URL = "http://192.168.100.21:3000/api/monitoring/ingest"
_CDE_MONITOR_DEFAULT_TLS_INSECURE = "false"

def _cde_monitor_get_conf(context, key, default=""):
    try:
        import os
        dag_run = context.get("dag_run") if hasattr(context, "get") else None
        conf = getattr(dag_run, "conf", None) or {}
        if hasattr(conf, "get"):
            val = conf.get(key)
            if val is not None and str(val).strip() != "":
                return str(val).strip()
        return str(os.environ.get(key, default) or "").strip()
    except Exception:
        return str(default or "").strip()

def _cde_monitor_load_airflow_conn(conn_id):
    if not conn_id:
        return {}
    try:
        from airflow.hooks.base import BaseHook
        from urllib.parse import urlparse
        conn = BaseHook.get_connection(conn_id)
        if not conn:
            return {}
        extra = {}
        try:
            extra = conn.extra_dejson if isinstance(conn.extra_dejson, dict) else {}
        except Exception:
            extra = {}

        url = str(extra.get("webhook_url") or extra.get("url") or "").strip()
        if not url:
            host = str(getattr(conn, "host", "") or "").strip()
            schema = str(getattr(conn, "schema", "") or "").strip()
            port = getattr(conn, "port", None)
            extra_path = str(extra.get("endpoint") or extra.get("path") or "").strip()
            if host:
                if host.lower().startswith(("http://", "https://")):
                    parsed = urlparse(host)
                    scheme = parsed.scheme
                    netloc = parsed.netloc
                    if port and ":" not in netloc:
                        netloc = f"{netloc}:{port}"
                    path_part = parsed.path or ""
                else:
                    scheme = schema.lower() if schema.lower() in ("http", "https") else "http"
                    netloc = f"{host}:{port}" if (port and ":" not in host) else host
                    path_part = schema if schema.startswith("/") else ""
                if extra_path:
                    path_part = extra_path if extra_path.startswith("/") else f"/{extra_path}"
                elif not path_part or path_part == "/":
                    path_part = "/api/monitoring/ingest"
                url = f"{scheme}://{netloc}{path_part}"

        api_key = str(getattr(conn, "password", "") or extra.get("api_key") or "").strip()
        tls_val = extra.get("tls_insecure")
        tls_insecure = None
        if tls_val is not None:
            tls_insecure = str(tls_val).strip().lower() in ("1", "true", "yes")
        return {
            "url": url,
            "api_key": api_key,
            "tls_insecure": tls_insecure,
        }
    except Exception:
        return {}

def _cde_monitor_node_marker(**context):
    try:
        ti = context.get("task_instance") or context.get("ti")
        dag_id = getattr(ti, "dag_id", "")
        run_id = getattr(ti, "run_id", "")
        task_id = getattr(ti, "task_id", "")
        print(f"[cde-monitoring] Node '{task_id}' executed (dag_id={dag_id}, run_id={run_id})")
    except Exception as mon_err:
        print(f"[cde-monitoring] marker warning (ignored): {mon_err}")

def _cde_monitor_post(context, status, event_type="task"):
    try:
        import json
        import os
        import re
        import ssl
        import traceback
        import urllib.request
        from datetime import datetime, timezone

        conn_id = _cde_monitor_get_conf(context, "MONITORING_CONN_ID", _CDE_MONITOR_DEFAULT_CONN_ID)
        conn_cfg = _cde_monitor_load_airflow_conn(conn_id)

        url = conn_cfg.get("url") or _cde_monitor_get_conf(context, "MONITORING_WEBHOOK_URL", _CDE_MONITOR_DEFAULT_URL)
        if not url:
            return

        api_key = conn_cfg.get("api_key") or _cde_monitor_get_conf(context, "MONITORING_API_KEY")
        if conn_cfg.get("tls_insecure") is not None:
            tls_insecure = bool(conn_cfg.get("tls_insecure"))
        else:
            tls_insecure = _cde_monitor_get_conf(context, "MONITORING_TLS_INSECURE", _CDE_MONITOR_DEFAULT_TLS_INSECURE).lower() == "true"

        has_ctx = hasattr(context, "get")
        dag = context.get("dag") if has_ctx else None
        dag_run = context.get("dag_run") if has_ctx else None
        ti = (context.get("task_instance") or context.get("ti")) if has_ctx else None
        task = context.get("task") if has_ctx else None
        exc = context.get("exception") if has_ctx else None

        def _iso(dt):
            if not dt:
                return None
            try:
                return dt.isoformat()
            except Exception:
                return str(dt)

        err_msg = ""
        if exc:
            try:
                err_msg = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
            except Exception:
                err_msg = str(exc)

        run_id_str = str(
            getattr(dag_run, "run_id", None)
            or getattr(ti, "run_id", None)
            or (context.get("run_id", "") if has_ctx else "")
            or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "")
            or ""
        )
        m_cde = re.match(r"^cde-job-run-(\d+)$", run_id_str, re.I)
        cde_run_id = os.environ.get("CDE_RUN_ID") or (m_cde.group(1) if m_cde else "")

        dag_id_str = str(
            getattr(dag, "dag_id", None)
            or getattr(ti, "dag_id", None)
            or getattr(dag_run, "dag_id", None)
            or os.environ.get("AIRFLOW_CTX_DAG_ID", "")
            or ""
        )
        now_iso = datetime.now(timezone.utc).isoformat()
        payload = {
            "event_type": event_type,
            "dag_id": dag_id_str,
            "run_id": run_id_str,
            "cde_job_name": os.environ.get("CDE_JOB_NAME") or dag_id_str,
            "cde_run_id": cde_run_id,
            "status": status,
            "started_at": _iso(getattr(ti, "start_date", None) if event_type == "task" else getattr(dag_run, "start_date", None)) or now_iso,
            "finished_at": _iso(getattr(ti, "end_date", None) if event_type == "task" else getattr(dag_run, "end_date", None)) or (now_iso if status in ("success", "failed", "skipped") else None),
            "triggered_by": os.environ.get("CDE_USER") or "cde",
        }

        if event_type == "task" and ti is not None:
            upstream_ids = []
            downstream_ids = []
            group_id = ""
            try:
                if task is not None:
                    upstream_ids = sorted(list(getattr(task, "upstream_task_ids", []) or []))
                    downstream_ids = sorted(list(getattr(task, "downstream_task_ids", []) or []))
                    tg = getattr(task, "task_group", None)
                    group_id = getattr(tg, "group_id", "") or ""
            except Exception:
                pass
            raw_try = int(getattr(ti, "try_number", 1) or 1)
            prev_try = getattr(ti, "prev_attempted_tries", None)
            if status in ("success", "failed", "up_for_retry"):
                if prev_try is not None and int(prev_try) >= 1:
                    eff_try = int(prev_try)
                else:
                    eff_try = max(1, raw_try - 1) if raw_try > 1 else 1
            else:
                eff_try = max(1, raw_try)
            payload.update({
                "task_id": getattr(ti, "task_id", ""),
                "try_number": eff_try,
                "operator": getattr(ti, "operator", None) or (type(task).__name__ if task is not None else ""),
                "duration_sec": getattr(ti, "duration", None),
                "error_message": err_msg[:4000] if err_msg else None,
                "hostname": getattr(ti, "hostname", None) or os.environ.get("HOSTNAME", ""),
                "extra": {
                    "upstream_task_ids": upstream_ids,
                    "downstream_task_ids": downstream_ids,
                    "group_id": group_id,
                },
            })

        body = json.dumps(payload, default=str).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["X-Monitoring-Key"] = api_key
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        ctx = ssl._create_unverified_context() if (tls_insecure and url.lower().startswith("https://")) else None
        with urllib.request.urlopen(req, timeout=3, context=ctx):
            pass
    except Exception as mon_err:
        print(f"[cde-monitoring] post skipped/failed (job continues): {mon_err}")

def _cde_monitor_on_execute(context):
    _cde_monitor_post(context, "running", "task")

def _cde_monitor_on_success(context):
    _cde_monitor_post(context, "success", "task")

def _cde_monitor_on_failure(context):
    _cde_monitor_post(context, "failed", "task")

def _cde_monitor_on_retry(context):
    _cde_monitor_post(context, "up_for_retry", "task")

def _cde_monitor_dag_success(context):
    _cde_monitor_post(context, "success", "dag")

def _cde_monitor_dag_failure(context):
    _cde_monitor_post(context, "failed", "dag")

MONITORING_DEFAULT_ARGS = {
    "on_execute_callback": _cde_monitor_on_execute,
    "on_success_callback": _cde_monitor_on_success,
    "on_failure_callback": _cde_monitor_on_failure,
    "on_retry_callback": _cde_monitor_on_retry,
}


def genericExecuteimpalashellNoparamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'Generic ExecuteImpalaShell_NOPARAM'."""
    default_params = {'QUERY_FILE': ''}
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

    with TaskGroup(group_id=group_id, default_args=MONITORING_DEFAULT_ARGS) as tg:

        # start-widget: Start
        Start = PythonOperator(
            task_id='Start',
            python_callable=_cde_monitor_node_marker,
        )

        # end-widget: End
        End = PythonOperator(
            task_id='End',
            python_callable=_cde_monitor_node_marker,
        )

        # Impala Task via Beeline untuk node 'shell-782b'
        shell_782b = BashOperator(
            task_id='shell_782b',
            env=impala_env,
            append_env=True,
            bash_command='set -u\nIMPALA_HOST="${impala_host:?impala_host belum diset di dag_run.conf / env}"\nIMPALA_PORT="${impala_port:-28000}"\nIMPALA_SCHEMA="${impala_schema:-default}"\nIMPALA_USER="${impala_user:?impala_user belum diset di dag_run.conf / env}"\nIMPALA_PASS="${impala_password:?impala_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-generic-executeimpalashell-noparam}"\nTRUSTSTORE_PATH="${impala_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${impala_truststore_password:-changeit}"\nIMPALA_JAR="${impala_jdbc_jar:-{DAG_DIR}/ImpalaJDBC41.jar}"\nexport HIVE_AUX_JARS_PATH="${IMPALA_JAR}"\nexport HADOOP_CLASSPATH="${IMPALA_JAR}:${HADOOP_CLASSPATH:-}"\nJDBC_URI="jdbc:impala://${IMPALA_HOST}:${IMPALA_PORT}/${IMPALA_SCHEMA};sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS};AuthMech=3;transportMode=http;httpPath=cliservice;ssl=1;SocketTimeout=0"\nSQL_PARAM=$(cat <<\'EOF_SQL_PARAM\'\n{SQL_PARAM}\nEOF_SQL_PARAM\n)\nif [ -z "$(printf \'%s\' "$SQL_PARAM" | tr -d \'[:space:]\')" ]; then echo "Error: Parameter SQL / Query kosong!" >&2; exit 1; fi\nSQL_FILE=""\nCLEANUP_SQL=""\nSQL_CLEAN="${SQL_PARAM%%#*}"\nif [ -f "$SQL_CLEAN" ]; then SQL_FILE="$SQL_CLEAN"; else\n  SQL_BASE="$(basename -- "$SQL_CLEAN" 2>/dev/null || true)"\n  if [ -n "$SQL_BASE" ] && [ -f "{DAG_DIR}/generic_executeimpalashell_noparam__shell_782b/${SQL_BASE}" ]; then SQL_FILE="{DAG_DIR}/generic_executeimpalashell_noparam__shell_782b/${SQL_BASE}";\n  elif [ -n "$SQL_BASE" ] && [ -f "{DAG_DIR}/${SQL_BASE}" ]; then SQL_FILE="{DAG_DIR}/${SQL_BASE}"; fi\nfi\nif [ -z "$SQL_FILE" ]; then\n  if [[ "$SQL_CLEAN" != *$\'\\n\'* ]] && [[ "${SQL_CLEAN,,}" == *.sql || "${SQL_CLEAN,,}" == *.hql ]]; then\n    echo "Error: File SQL \'${SQL_BASE}\' tidak ditemukan di {DAG_DIR}/generic_executeimpalashell_noparam__shell_782b/ maupun {DAG_DIR}/ (param: $SQL_PARAM)" >&2; exit 1\n  fi\n  SQL_FILE="/tmp/shell_782b_$$.sql"\n  printf \'%s;\\n\' "$SQL_PARAM" > "$SQL_FILE"\n  CLEANUP_SQL="$SQL_FILE"\nfi\nbeeline --isolation=TRANSACTION_READ_UNCOMMITTED -d com.cloudera.impala.jdbc.Driver -u "$JDBC_URI" -n "$IMPALA_USER" -p "$IMPALA_PASS" -f "$SQL_FILE"\nRC=$?\n[ -n "$CLEANUP_SQL" ] && rm -f "$CLEANUP_SQL"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/generic-executeimpalashell-noparam')).replace('{SQL_PARAM}', _sub('${QUERY_FILE}#QUERY.sql')),
        )

        Start >> shell_782b
        shell_782b >> End

    return tg
