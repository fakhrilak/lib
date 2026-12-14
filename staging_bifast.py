# Nama File: lib/stagingBifastGroup.py
# Subworkflow: Staging BIFAST

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from get_file_from_ftp_by_pattern import getFileFromFtpByPatternGroup
from parse_delimitedfile_to_parquet_bifast import parseDelimitedfileToParquetBifastGroup

PARAM_SPEC = {'stagingBifastGroup': {'FILE_PATTERN': {'default': '', 'help': 'Parameter ${FILE_PATTERN}'}, 'TARGET_TABLE': {'default': '', 'help': 'Parameter ${TARGET_TABLE}'}}}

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


def stagingBifastGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'Staging BIFAST'."""
    default_params = {'FILE_PATTERN': '', 'TARGET_TABLE': ''}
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

        params_subworkflow_e1fb = {
            'FTP_HOST': _sub('192.168.100.21'),
            'FTP_PORT': _sub('22'),
            'FTP_USER': _sub('cml_user1'),
            'FTP_PASS': _sub('/user/cml_user1/bifast/conf/pass_sftp.txt'),
            'DATALAKE_AREA': _sub('/user/cml_user1/bifast/datalake/landing'),
            'TARGET_SCHEMA': _sub('landing_bifast'),
            'TARGET_TABLE': _sub('${TARGET_TABLE}'),
            'FILE_PATTERN': _sub('${FILE_PATTERN}'),
        }
        subworkflow_e1fb = getFileFromFtpByPatternGroup(group_id='subworkflow_e1fb', params=params_subworkflow_e1fb)

        params_subworkflow_f41c = {
            'SOURCE_AREA': _sub('/user/cml_user1/bifast/datalake/landing'),
            'SOURCE_SCHEMA': _sub('landing_bifast'),
            'SOURCE_TABLE': _sub('${TARGET_TABLE}'),
            'TARGET_AREA': _sub('/user/cml_user1/bifast/datalake/staging'),
            'TARGET_SCHEMA': _sub('staging_bifast'),
            'TARGET_TABLE': _sub('${TARGET_TABLE}'),
            'ARCHIVE_AREA': _sub('/user/cml_user1/bifast/datalake/raw'),
            'ARCHIVE_SCHEMA': _sub('raw_bifast'),
            'ARCHIVE_TABLE': _sub('${TARGET_TABLE}'),
            'FILE_DELIMITER': _sub('|'),
            'FILE_FLAG_HEADER': _sub('true'),
            'FILE_PATTERN': _sub('${FILE_PATTERN}'),
            'FILE_QUOTE': _sub('"\\""'),
            'FILE_ESCAPE': _sub('÷'),
        }
        subworkflow_f41c = parseDelimitedfileToParquetBifastGroup(group_id='subworkflow_f41c', params=params_subworkflow_f41c)

        # Hive Task via Beeline untuk node 'hive2-2690'
        hive2_2690 = BashOperator(
            task_id='hive2_2690',
            env=beeline_env,
            append_env=True,
            bash_command='set -u\nHS2_HOST="${beeline_host:?beeline_host belum diset di dag_run.conf / env}"\nHS2_PORT="${beeline_port:-10001}"\nHS2_SCHEMA="${beeline_schema:-default}"\nHS2_USER="${beeline_user:?beeline_user belum diset di dag_run.conf / env}"\nHS2_PASS="${beeline_password:?beeline_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-staging-bifast}"\nTRUSTSTORE_PATH="${beeline_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${beeline_truststore_password:-changeit}"\nJDBC_URI="jdbc:hive2://${HS2_HOST}:${HS2_PORT}/${HS2_SCHEMA};transportMode=http;httpPath=cliservice;ssl=true;sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS}"\nHQL_PARAM=$(cat <<\'EOF_HQL_PARAM\'\n{HQL_PARAM}\nEOF_HQL_PARAM\n)\nif [ -z "$(printf \'%s\' "$HQL_PARAM" | tr -d \'[:space:]\')" ]; then echo "Error: Parameter HQL / SQL kosong!" >&2; exit 1; fi\nHQL_FILE=""\nCLEANUP_HQL=""\nHQL_CLEAN="${HQL_PARAM%%#*}"\nif [ -f "$HQL_CLEAN" ]; then HQL_FILE="$HQL_CLEAN"; else\n  HQL_BASE="$(basename -- "$HQL_CLEAN" 2>/dev/null || true)"\n  if [ -n "$HQL_BASE" ] && [ -f "{DAG_DIR}/staging_bifast__hive2_2690/${HQL_BASE}" ]; then HQL_FILE="{DAG_DIR}/staging_bifast__hive2_2690/${HQL_BASE}";\n  elif [ -n "$HQL_BASE" ] && [ -f "{DAG_DIR}/${HQL_BASE}" ]; then HQL_FILE="{DAG_DIR}/${HQL_BASE}"; fi\nfi\nif [ -z "$HQL_FILE" ]; then\n  if [[ "$HQL_CLEAN" != *$\'\\n\'* ]] && [[ "${HQL_CLEAN,,}" == *.sql || "${HQL_CLEAN,,}" == *.hql ]]; then\n    echo "Error: File SQL \'${HQL_BASE}\' tidak ditemukan di {DAG_DIR}/staging_bifast__hive2_2690/ maupun {DAG_DIR}/ (param: $HQL_PARAM)" >&2; exit 1\n  fi\n  HQL_FILE="/tmp/hive2_2690_$$.hql"\n  printf \'%s\\n\' "$HQL_PARAM" > "$HQL_FILE"\n  CLEANUP_HQL="$HQL_FILE"\nfi\nbeeline -u "$JDBC_URI" -n "$HS2_USER" -p "$HS2_PASS" -f "$HQL_FILE"\nRC=$?\n[ -n "$CLEANUP_HQL" ] && rm -f "$CLEANUP_HQL"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/staging-bifast')).replace('{HQL_PARAM}', _sub('/user/cml_user1/bifast/sql/load_${TARGET_TABLE}.sql#QUERY.sql')),
        )

        Start >> subworkflow_e1fb
        subworkflow_e1fb >> subworkflow_f41c
        subworkflow_f41c >> hive2_2690
        hive2_2690 >> End

    return tg
