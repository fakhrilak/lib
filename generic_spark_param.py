# Nama File: lib/genericSparkParamGroup.py
# Subworkflow: generic-spark-param

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PARAM_SPEC = {'genericSparkParamGroup': {'ARG1': {'default': '', 'help': 'Parameter ${ARG1}'}, 'ARG2': {'default': '', 'help': 'Parameter ${ARG2}'}, 'ARG3': {'default': '', 'help': 'Parameter ${ARG3}'}}}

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


def genericSparkParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'generic-spark-param'."""
    default_params = {'ARG1': '', 'ARG2': '', 'ARG3': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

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

        # Shell Execute Task: shell-e124
        bash_cmd_shell_e124 = f"cd {DAG_DIR}/generic_spark_param__shell_e124 || exit 1\n" + _sub("""
bash ./pyspark3-using-shell.sh "${ARG1}" "${ARG2}" "${ARG3}"
""")
        shell_e124 = BashOperator(
            task_id='shell_e124',
            bash_command=bash_cmd_shell_e124,
        )

        Start >> shell_e124
        shell_e124 >> End

    return tg
