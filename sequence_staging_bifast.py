# Nama File: lib/sequenceStagingBifastGroup.py
# Subworkflow: Sequence Staging BIFAST

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.python import PythonOperator
from staging_bifast import stagingBifastGroup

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


def sequenceStagingBifastGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'Sequence Staging BIFAST'."""
    default_params = {}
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

        params_subworkflow_b61a = {
            'TARGET_TABLE': _sub('bifast_fee_calculation_detail_report_daily'),
            'FILE_PATTERN': _sub('FEECALCULATIONDETAIL_Daily_[0-9]{8}.txt'),
        }
        subworkflow_b61a = stagingBifastGroup(group_id='subworkflow_b61a', params=params_subworkflow_b61a)

        params_subworkflow_8024 = {
            'TARGET_TABLE': _sub('bifast_fee_calculation_summary_report_daily'),
            'FILE_PATTERN': _sub('FEECALCULATIONSUMMARY_Daily_[0-9]{8}.txt'),
        }
        subworkflow_8024 = stagingBifastGroup(group_id='subworkflow_8024', params=params_subworkflow_8024)

        # fork-widget: fork-25e5
        fork_25e5 = PythonOperator(
            task_id='fork_25e5',
            python_callable=_cde_monitor_node_marker,
        )

        # join-widget: join-bd05
        join_bd05 = PythonOperator(
            task_id='join_bd05',
            python_callable=_cde_monitor_node_marker,
        )

        params_subworkflow_c94b = {
            'TARGET_TABLE': _sub('bifast_rpp_trnx_log_data'),
            'FILE_PATTERN': _sub('RPNX_LOG_DATA_[0-9]{8}_[0-9]+.*.txt'),
        }
        subworkflow_c94b = stagingBifastGroup(group_id='subworkflow_c94b', params=params_subworkflow_c94b)

        params_subworkflow_8e2d = {
            'TARGET_TABLE': _sub('bifast_bank'),
            'FILE_PATTERN': _sub('BANK_[0-9]{8}.txt'),
            'SCRIPT_INSERT_STAGING': _sub('/user/cml_user1/bifast/sql/load_bifast_bank.sql'),
        }
        subworkflow_8e2d = stagingBifastGroup(group_id='subworkflow_8e2d', params=params_subworkflow_8e2d)

        params_subworkflow_f53b = {
            'TARGET_TABLE': _sub('bifast_bank_audit_log'),
            'FILE_PATTERN': _sub('BANK_AUDIT_LOG_[0-9]{8}.txt'),
        }
        subworkflow_f53b = stagingBifastGroup(group_id='subworkflow_f53b', params=params_subworkflow_f53b)

        params_subworkflow_6bd8 = {
            'TARGET_TABLE': _sub('bifast_account_report'),
            'FILE_PATTERN': _sub('REPORT_Daily_[0-9]{8}_[0-9]+.txt'),
        }
        subworkflow_6bd8 = stagingBifastGroup(group_id='subworkflow_6bd8', params=params_subworkflow_6bd8)

        params_subworkflow_d20b = {
            'TARGET_TABLE': _sub('bifast_transaction_report'),
            'FILE_PATTERN': _sub('TRANSACTION_Daily_[0-9]{8}_ALL_[0-9]+.txt'),
        }
        subworkflow_d20b = stagingBifastGroup(group_id='subworkflow_d20b', params=params_subworkflow_d20b)

        params_subworkflow_b6f6 = {
            'TARGET_TABLE': _sub('bifast_consolidated_member_statement_report'),
            'FILE_PATTERN': _sub('CONSOLIDATEDMEMBERSTATEMENT_[0-9]{8}_[0-9]+.txt'),
        }
        subworkflow_b6f6 = stagingBifastGroup(group_id='subworkflow_b6f6', params=params_subworkflow_b6f6)

        params_subworkflow_83ae = {
            'TARGET_TABLE': _sub('bifast_fee_calculation_summary_report_monthly'),
            'FILE_PATTERN': _sub('FEECALCULATIONSUMMARY_Monthly_[0-9]{8}.txt'),
        }
        subworkflow_83ae = stagingBifastGroup(group_id='subworkflow_83ae', params=params_subworkflow_83ae)

        params_subworkflow_a538 = {
            'TARGET_TABLE': _sub('bifast_fee_calculation_detail_report_monthly'),
            'FILE_PATTERN': _sub('FEECALCULATIONDETAIL_Monthly_[0-9]{8}.txt'),
        }
        subworkflow_a538 = stagingBifastGroup(group_id='subworkflow_a538', params=params_subworkflow_a538)

        params_subworkflow_af80 = {
            'TARGET_TABLE': _sub('bifast_fee_calculation_detail_report_weekly'),
            'FILE_PATTERN': _sub('FEECALCULATIONDETAIL_Weekly_[0-9]{8}.txt'),
        }
        subworkflow_af80 = stagingBifastGroup(group_id='subworkflow_af80', params=params_subworkflow_af80)

        params_subworkflow_860e = {
            'TARGET_TABLE': _sub('bifast_fee_calculation_summary_report_weekly'),
            'FILE_PATTERN': _sub('FEECALCULATIONSUMMARY_Weekly_[0-9]{8}.txt'),
        }
        subworkflow_860e = stagingBifastGroup(group_id='subworkflow_860e', params=params_subworkflow_860e)

        params_subworkflow_43c3 = {
            'TARGET_TABLE': _sub('bifast_member_statement_report'),
            'FILE_PATTERN': _sub('^MEMBERSTATEMENT_[0-9]{8}_[0-9]+.txt'),
        }
        subworkflow_43c3 = stagingBifastGroup(group_id='subworkflow_43c3', params=params_subworkflow_43c3)

        params_subworkflow_b24f = {
            'TARGET_TABLE': _sub('bifast_monthly_acc_report_per_participant'),
            'FILE_PATTERN': _sub('MONTHLY_ACCOUNT_[0-9]{8}.txt'),
        }
        subworkflow_b24f = stagingBifastGroup(group_id='subworkflow_b24f', params=params_subworkflow_b24f)

        params_subworkflow_b123 = {
            'TARGET_TABLE': _sub('rekon_bifast_rtgs'),
            'FILE_PATTERN': _sub('Recon_BIFAST_RTGS_[0-9]{8}_[0-9]+.txt'),
        }
        subworkflow_b123 = stagingBifastGroup(group_id='subworkflow_b123', params=params_subworkflow_b123)

        Start >> fork_25e5
        subworkflow_b61a >> subworkflow_6bd8
        subworkflow_8024 >> subworkflow_d20b
        fork_25e5 >> subworkflow_b61a
        fork_25e5 >> subworkflow_8024
        fork_25e5 >> subworkflow_c94b
        fork_25e5 >> subworkflow_8e2d
        join_bd05 >> End
        subworkflow_c94b >> subworkflow_43c3
        subworkflow_8e2d >> subworkflow_b24f
        subworkflow_f53b >> join_bd05
        subworkflow_6bd8 >> subworkflow_b6f6
        subworkflow_d20b >> subworkflow_83ae
        subworkflow_b6f6 >> subworkflow_b123
        subworkflow_83ae >> subworkflow_860e
        subworkflow_a538 >> subworkflow_af80
        subworkflow_af80 >> join_bd05
        subworkflow_860e >> join_bd05
        subworkflow_43c3 >> subworkflow_a538
        subworkflow_b24f >> subworkflow_f53b
        subworkflow_b123 >> join_bd05

    return tg
