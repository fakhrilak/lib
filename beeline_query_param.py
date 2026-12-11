# Nama File: lib/beelineQueryParamGroup.py
# Subworkflow: beeline-query-param

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PARAM_SPEC = {'beelineQueryParamGroup': {'QUERY': {'default': '', 'help': 'Parameter ${QUERY}'}}}

# ===== CDE Node Monitoring Callback (reads .env via dag_run.conf / os.environ) =====
_CDE_MONITOR_DEFAULT_URL = "http://192.168.100.21:3000/api/monitoring/ingest"
_CDE_MONITOR_DEFAULT_TLS_INSECURE = "false"

def _cde_monitor_get_conf(context, key, default=""):
    import os
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    val = conf.get(key)
    if val is not None and str(val).strip() != "":
        return str(val).strip()
    return str(os.environ.get(key, default) or "").strip()

def _cde_monitor_node_marker(**context):
    ti = context.get("task_instance") or context.get("ti")
    dag_id = getattr(ti, "dag_id", "")
    run_id = getattr(ti, "run_id", "")
    task_id = getattr(ti, "task_id", "")
    print(f"[cde-monitoring] Node '{task_id}' executed (dag_id={dag_id}, run_id={run_id})")

def _cde_monitor_read_task_log(ti, max_chars=65536):
    import glob
    import os
    if not ti:
        return ""
    candidates = []
    fp = getattr(ti, "log_filepath", None)
    if fp:
        candidates.append(str(fp))
    try:
        from airflow.configuration import conf as af_conf
        base_log = af_conf.get("logging", "base_log_folder", fallback="")
    except Exception:
        base_log = os.path.join(os.environ.get("AIRFLOW_HOME", "/opt/airflow"), "logs")
    if base_log and os.path.isdir(base_log):
        dag_id = getattr(ti, "dag_id", "")
        run_id = getattr(ti, "run_id", "")
        task_id = getattr(ti, "task_id", "")
        try_num = getattr(ti, "try_number", 1) or 1
        candidates.append(
            os.path.join(base_log, f"dag_id={dag_id}", f"run_id={run_id}", f"task_id={task_id}", f"attempt={try_num}.log")
        )
        candidates.extend(
            glob.glob(os.path.join(base_log, f"dag_id={dag_id}", "**", f"task_id={task_id}", "*.log"), recursive=True)
        )
        candidates.extend(
            glob.glob(os.path.join(base_log, dag_id, task_id, "**", "*.log"), recursive=True)
        )
    for p in candidates:
        if p and os.path.isfile(p):
            try:
                with open(p, "r", encoding="utf-8", errors="replace") as fh:
                    data = fh.read()
                return data[-max_chars:] if len(data) > max_chars else data
            except Exception:
                continue
    return ""

def _cde_monitor_post(context, status, event_type="task"):
    import json
    import os
    import ssl
    import traceback
    import urllib.request
    from datetime import datetime, timezone

    url = _cde_monitor_get_conf(context, "MONITORING_WEBHOOK_URL", _CDE_MONITOR_DEFAULT_URL)
    if not url:
        return

    api_key = _cde_monitor_get_conf(context, "MONITORING_API_KEY")
    tls_insecure = _cde_monitor_get_conf(context, "MONITORING_TLS_INSECURE", _CDE_MONITOR_DEFAULT_TLS_INSECURE).lower() == "true"

    dag = context.get("dag")
    dag_run = context.get("dag_run")
    ti = context.get("task_instance") or context.get("ti")
    exc = context.get("exception")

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

    log_text = _cde_monitor_read_task_log(ti) if event_type == "task" else ""
    if err_msg and err_msg not in log_text:
        log_text = (log_text + "\n\n--- Exception ---\n" + err_msg).strip()

    now_iso = datetime.now(timezone.utc).isoformat()
    payload = {
        "event_type": event_type,
        "dag_id": getattr(dag, "dag_id", None) or getattr(ti, "dag_id", None) or getattr(dag_run, "dag_id", ""),
        "run_id": getattr(dag_run, "run_id", None) or getattr(ti, "run_id", None) or context.get("run_id", ""),
        "cde_job_name": os.environ.get("CDE_JOB_NAME") or getattr(dag, "dag_id", ""),
        "cde_run_id": os.environ.get("CDE_RUN_ID") or "",
        "status": status,
        "started_at": _iso(getattr(ti, "start_date", None) if event_type == "task" else getattr(dag_run, "start_date", None)) or now_iso,
        "finished_at": _iso(getattr(ti, "end_date", None) if event_type == "task" else getattr(dag_run, "end_date", None)) or (now_iso if status in ("success", "failed", "skipped") else None),
        "triggered_by": os.environ.get("CDE_USER") or "cde",
    }

    if event_type == "task" and ti is not None:
        payload.update({
            "task_id": getattr(ti, "task_id", ""),
            "try_number": int(getattr(ti, "try_number", 1) or 1),
            "operator": getattr(ti, "operator", None) or type(context.get("task")).__name__,
            "duration_sec": getattr(ti, "duration", None),
            "log_text": log_text,
            "log_url": getattr(ti, "log_url", None) or "",
            "error_message": err_msg[:4000] if err_msg else None,
            "hostname": getattr(ti, "hostname", None) or os.environ.get("HOSTNAME", ""),
        })

    try:
        body = json.dumps(payload, default=str).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["X-Monitoring-Key"] = api_key
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        ctx = ssl._create_unverified_context() if (tls_insecure and url.lower().startswith("https://")) else None
        with urllib.request.urlopen(req, timeout=5, context=ctx):
            pass
    except Exception as mon_err:
        print(f"[cde-monitoring] failed to post event: {mon_err}")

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
