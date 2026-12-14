# Nama File: lib/prodSequenceDmBifast2New2Group.py
# Subworkflow: PROD Sequence DM BIFAST_2 New2

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.python import PythonOperator
from prod_dm_bifast_2_hive import prodDmBifast2HiveGroup
from prod_dm_bifast_2_new import prodDmBifast2NewGroup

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


def prodSequenceDmBifast2New2Group(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'PROD Sequence DM BIFAST_2 New2'."""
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

        params_subworkflow_8e6a = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_MANDATE_REGISTRATION_CB'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_MANDATE_REGISTRATION_CB'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_8e6a = prodDmBifast2NewGroup(group_id='subworkflow_8e6a', params=params_subworkflow_8e6a)

        # fork-widget: fork-2550
        fork_2550 = PythonOperator(
            task_id='fork_2550',
            python_callable=_cde_monitor_node_marker,
        )

        # join-widget: join-0049
        join_0049 = PythonOperator(
            task_id='join_0049',
            python_callable=_cde_monitor_node_marker,
        )

        params_subworkflow_126b = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_MANDATE_MASTER_FR'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_MANDATE_MASTER_FR'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_126b = prodDmBifast2NewGroup(group_id='subworkflow_126b', params=params_subworkflow_126b)

        params_subworkflow_4abb = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BULK_CR_TF_TRX_RECAP_MONTHLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BULK_CR_TF_TRX_RECAP_MONTHLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_4abb = prodDmBifast2NewGroup(group_id='subworkflow_4abb', params=params_subworkflow_4abb)

        params_subworkflow_6198 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BULK_CR_TF_TRX_RECAP_DAILY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BULK_CR_TF_TRX_RECAP_DAILY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_6198 = prodDmBifast2NewGroup(group_id='subworkflow_6198', params=params_subworkflow_6198)

        params_subworkflow_192c = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BULK_CR_TF_TRX_DTL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BULK_CR_TF_TRX_DTL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_192c = prodDmBifast2NewGroup(group_id='subworkflow_192c', params=params_subworkflow_192c)

        params_subworkflow_7ce8 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BULK_CR_TF_TRX_RECAP_WEEKLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BULK_CR_TF_TRX_RECAP_WEEKLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_7ce8 = prodDmBifast2NewGroup(group_id='subworkflow_7ce8', params=params_subworkflow_7ce8)

        params_subworkflow_e42b = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BULK_CR_TF_TRX_RECAP'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BULK_CR_TF_TRX_RECAP'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_e42b = prodDmBifast2NewGroup(group_id='subworkflow_e42b', params=params_subworkflow_e42b)

        params_subworkflow_adb1 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_LIQUIDITY_MGMT_PESERTA_CB'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_LIQUIDITY_MGMT_PESERTA_CB'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_adb1 = prodDmBifast2NewGroup(group_id='subworkflow_adb1', params=params_subworkflow_adb1)

        params_subworkflow_4d1c = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BILLER_REG_CB'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BILLER_REG_CB'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_4d1c = prodDmBifast2NewGroup(group_id='subworkflow_4d1c', params=params_subworkflow_4d1c)

        params_subworkflow_8b2c = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_BILLER_DETAIL_FR'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_BILLER_DETAIL_FR'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_8b2c = prodDmBifast2NewGroup(group_id='subworkflow_8b2c', params=params_subworkflow_8b2c)

        params_subworkflow_0f5c = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_LIQUIDITY_MGMT_REKAP_CB'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_LIQUIDITY_MGMT_REKAP_CB'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_0f5c = prodDmBifast2NewGroup(group_id='subworkflow_0f5c', params=params_subworkflow_0f5c)

        params_subworkflow_e5a4 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_ACCOUNT_REPORT'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_ACCOUNT_REPORT'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_e5a4 = prodDmBifast2NewGroup(group_id='subworkflow_e5a4', params=params_subworkflow_e5a4)

        params_subworkflow_3640 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_TRANSACTION_TYPE'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_TRANSACTION_TYPE'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_3640 = prodDmBifast2NewGroup(group_id='subworkflow_3640', params=params_subworkflow_3640)

        # fork-widget: fork-e5b4
        fork_e5b4 = PythonOperator(
            task_id='fork_e5b4',
            python_callable=_cde_monitor_node_marker,
        )

        # join-widget: join-d6ba
        join_d6ba = PythonOperator(
            task_id='join_d6ba',
            python_callable=_cde_monitor_node_marker,
        )

        params_subworkflow_aa6e = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_ST_REASON_CODE'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_ST_REASON_CODE'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_aa6e = prodDmBifast2NewGroup(group_id='subworkflow_aa6e', params=params_subworkflow_aa6e)

        params_subworkflow_5279 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_ACC_TYPE'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_ACC_TYPE'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_5279 = prodDmBifast2NewGroup(group_id='subworkflow_5279', params=params_subworkflow_5279)

        params_subworkflow_182f = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_CATEGORY_PURPOSE'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_CATEGORY_PURPOSE'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_182f = prodDmBifast2NewGroup(group_id='subworkflow_182f', params=params_subworkflow_182f)

        params_subworkflow_1ef8 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_CUST_HOMETOWN'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_CUST_HOMETOWN'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_1ef8 = prodDmBifast2NewGroup(group_id='subworkflow_1ef8', params=params_subworkflow_1ef8)

        params_subworkflow_ddf5 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_CUST_RES_STATUS'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_CUST_RES_STATUS'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_ddf5 = prodDmBifast2NewGroup(group_id='subworkflow_ddf5', params=params_subworkflow_ddf5)

        params_subworkflow_0970 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_CUST_TYPE'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_CUST_TYPE'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_0970 = prodDmBifast2NewGroup(group_id='subworkflow_0970', params=params_subworkflow_0970)

        params_subworkflow_1711 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_PARTICIPANT_CLASS'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_PARTICIPANT_CLASS'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_1711 = prodDmBifast2NewGroup(group_id='subworkflow_1711', params=params_subworkflow_1711)

        params_subworkflow_1fed = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_PAYMENT_CH'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_PAYMENT_CH'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_1fed = prodDmBifast2NewGroup(group_id='subworkflow_1fed', params=params_subworkflow_1fed)

        params_subworkflow_eae1 = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_PROXY_TYPE'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_PROXY_TYPE'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_eae1 = prodDmBifast2NewGroup(group_id='subworkflow_eae1', params=params_subworkflow_eae1)

        params_subworkflow_40ac = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_PARTICIPANT_LIST'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_PARTICIPANT_LIST'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_40ac = prodDmBifast2NewGroup(group_id='subworkflow_40ac', params=params_subworkflow_40ac)

        params_subworkflow_0d7d = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_DD_TRX_DETAIL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_DD_TRX_DETAIL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_0d7d = prodDmBifast2HiveGroup(group_id='subworkflow_0d7d', params=params_subworkflow_0d7d)

        params_subworkflow_4314 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_DD_TRX_RECAP_DAILY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_DD_TRX_RECAP_DAILY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_4314 = prodDmBifast2HiveGroup(group_id='subworkflow_4314', params=params_subworkflow_4314)

        params_subworkflow_76c7 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_DD_TRX_RECAP_WEEKLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_DD_TRX_RECAP_WEEKLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_76c7 = prodDmBifast2HiveGroup(group_id='subworkflow_76c7', params=params_subworkflow_76c7)

        params_subworkflow_de9f = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_DD_TRX_RECAP_MONTHLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_DD_TRX_RECAP_MONTHLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_de9f = prodDmBifast2HiveGroup(group_id='subworkflow_de9f', params=params_subworkflow_de9f)

        params_subworkflow_2cde = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_DD_TRX_RECAP'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_DD_TRX_RECAP'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_2cde = prodDmBifast2HiveGroup(group_id='subworkflow_2cde', params=params_subworkflow_2cde)

        params_subworkflow_1759 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_DD_TRX_CB'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_DD_TRX_CB'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_1759 = prodDmBifast2NewGroup(group_id='subworkflow_1759', params=params_subworkflow_1759)

        params_subworkflow_58a1 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RFP_TRX_RECAP_DAILY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RFP_TRX_RECAP_DAILY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_58a1 = prodDmBifast2NewGroup(group_id='subworkflow_58a1', params=params_subworkflow_58a1)

        params_subworkflow_1a02 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RFP_TRX_RECAP_WEEKLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RFP_TRX_RECAP_WEEKLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_1a02 = prodDmBifast2NewGroup(group_id='subworkflow_1a02', params=params_subworkflow_1a02)

        params_subworkflow_ff06 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RFP_TRX_RECAP_MONTHLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RFP_TRX_RECAP_MONTHLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_ff06 = prodDmBifast2NewGroup(group_id='subworkflow_ff06', params=params_subworkflow_ff06)

        params_subworkflow_dd5d = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RFP_TRX_RECAP'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RFP_TRX_RECAP'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_dd5d = prodDmBifast2NewGroup(group_id='subworkflow_dd5d', params=params_subworkflow_dd5d)

        params_subworkflow_4cb5 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RFP_REQ_DTL_FR'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RFP_REQ_DTL_FR'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_4cb5 = prodDmBifast2NewGroup(group_id='subworkflow_4cb5', params=params_subworkflow_4cb5)

        params_subworkflow_3496 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_PROXY_REG_CB'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_PROXY_REG_CB'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_3496 = prodDmBifast2NewGroup(group_id='subworkflow_3496', params=params_subworkflow_3496)

        params_subworkflow_a121 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_TRANSAKSI'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_TRANSAKSI'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_a121 = prodDmBifast2NewGroup(group_id='subworkflow_a121', params=params_subworkflow_a121)

        params_subworkflow_443e = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_TRANSAKSI_7DAYS'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_TRANSAKSI_7DAYS'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_443e = prodDmBifast2NewGroup(group_id='subworkflow_443e', params=params_subworkflow_443e)

        params_subworkflow_3645 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_TRANSAKSI_AGR1'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_TRANSAKSI_AGR1'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_3645 = prodDmBifast2NewGroup(group_id='subworkflow_3645', params=params_subworkflow_3645)

        params_subworkflow_d6ea = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_TRANSAKSI_AGR2'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_TRANSAKSI_AGR2'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_d6ea = prodDmBifast2NewGroup(group_id='subworkflow_d6ea', params=params_subworkflow_d6ea)

        params_subworkflow_8f9c = {
            'TARGET_TABLE_NAME': _sub('D_BIFAST_BANK'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE D_BIFAST_BANK'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_8f9c = prodDmBifast2NewGroup(group_id='subworkflow_8f9c', params=params_subworkflow_8f9c)

        params_subworkflow_633e = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RFP_TRX_DETAIL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RFP_TRX_DETAIL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_633e = prodDmBifast2NewGroup(group_id='subworkflow_633e', params=params_subworkflow_633e)

        params_subworkflow_eb76 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION_DAILY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION_DAILY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_eb76 = prodDmBifast2NewGroup(group_id='subworkflow_eb76', params=params_subworkflow_eb76)

        params_subworkflow_670d = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_REJECT_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_REJECT_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_670d = prodDmBifast2NewGroup(group_id='subworkflow_670d', params=params_subworkflow_670d)

        # fork-widget: fork-1366
        fork_1366 = PythonOperator(
            task_id='fork_1366',
            python_callable=_cde_monitor_node_marker,
        )

        # join-widget: join-ab0f
        join_ab0f = PythonOperator(
            task_id='join_ab0f',
            python_callable=_cde_monitor_node_marker,
        )

        params_subworkflow_0aea = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_RECEIVED_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_RECEIVED_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_0aea = prodDmBifast2NewGroup(group_id='subworkflow_0aea', params=params_subworkflow_0aea)

        params_subworkflow_7f49 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_SENT_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_SENT_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_7f49 = prodDmBifast2NewGroup(group_id='subworkflow_7f49', params=params_subworkflow_7f49)

        params_subworkflow_2c42 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION_MONTHLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION_MONTHLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_2c42 = prodDmBifast2NewGroup(group_id='subworkflow_2c42', params=params_subworkflow_2c42)

        params_subworkflow_b8e0 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION_WEEKLY'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION_WEEKLY'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_b8e0 = prodDmBifast2NewGroup(group_id='subworkflow_b8e0', params=params_subworkflow_b8e0)

        # fork-widget: fork-9b68
        fork_9b68 = PythonOperator(
            task_id='fork_9b68',
            python_callable=_cde_monitor_node_marker,
        )

        # join-widget: join-c2df
        join_c2df = PythonOperator(
            task_id='join_c2df',
            python_callable=_cde_monitor_node_marker,
        )

        params_subworkflow_e238 = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_INDIV_CR_TF_TRX_RECAPITULATION'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_e238 = prodDmBifast2NewGroup(group_id='subworkflow_e238', params=params_subworkflow_e238)

        params_subworkflow_f4dd = {
            'TARGET_TABLE_NAME': _sub('F_BIFAST_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_ORACLE': _sub('TRUNCATE TABLE F_BIFAST_INDIV_CR_TF_TRX_DETAIL'),
            'WHERE_HIVE': _sub('WHERE 1=1'),
        }
        subworkflow_f4dd = prodDmBifast2NewGroup(group_id='subworkflow_f4dd', params=params_subworkflow_f4dd)

        Start >> fork_e5b4
        subworkflow_8e6a >> subworkflow_0d7d
        fork_2550 >> subworkflow_126b
        fork_2550 >> subworkflow_192c
        fork_2550 >> subworkflow_f4dd
        join_0049 >> End
        subworkflow_126b >> subworkflow_8b2c
        subworkflow_4abb >> subworkflow_e42b
        subworkflow_6198 >> subworkflow_7ce8
        subworkflow_192c >> subworkflow_6198
        subworkflow_7ce8 >> subworkflow_4abb
        subworkflow_e42b >> subworkflow_8e6a
        subworkflow_adb1 >> subworkflow_0f5c
        subworkflow_4d1c >> subworkflow_e5a4
        subworkflow_8b2c >> subworkflow_4d1c
        subworkflow_0f5c >> subworkflow_633e
        subworkflow_e5a4 >> subworkflow_adb1
        subworkflow_3640 >> subworkflow_5279
        fork_e5b4 >> subworkflow_aa6e
        fork_e5b4 >> subworkflow_3640
        join_d6ba >> fork_2550
        subworkflow_aa6e >> subworkflow_182f
        subworkflow_5279 >> subworkflow_1ef8
        subworkflow_182f >> subworkflow_ddf5
        subworkflow_1ef8 >> subworkflow_0970
        subworkflow_ddf5 >> subworkflow_1711
        subworkflow_0970 >> subworkflow_1fed
        subworkflow_1711 >> subworkflow_eae1
        subworkflow_1fed >> subworkflow_40ac
        subworkflow_eae1 >> subworkflow_8f9c
        subworkflow_40ac >> join_d6ba
        subworkflow_0d7d >> subworkflow_4314
        subworkflow_4314 >> subworkflow_76c7
        subworkflow_76c7 >> subworkflow_de9f
        subworkflow_de9f >> subworkflow_2cde
        subworkflow_2cde >> subworkflow_1759
        subworkflow_1759 >> join_0049
        subworkflow_58a1 >> subworkflow_1a02
        subworkflow_1a02 >> subworkflow_ff06
        subworkflow_ff06 >> subworkflow_dd5d
        subworkflow_dd5d >> subworkflow_4cb5
        subworkflow_4cb5 >> subworkflow_3496
        subworkflow_3496 >> subworkflow_a121
        subworkflow_a121 >> subworkflow_443e
        subworkflow_443e >> subworkflow_3645
        subworkflow_3645 >> subworkflow_d6ea
        subworkflow_d6ea >> join_0049
        subworkflow_8f9c >> join_d6ba
        subworkflow_633e >> subworkflow_58a1
        subworkflow_eb76 >> fork_9b68
        subworkflow_670d >> join_ab0f
        fork_1366 >> subworkflow_eb76
        fork_1366 >> subworkflow_670d
        fork_1366 >> subworkflow_0aea
        fork_1366 >> subworkflow_7f49
        join_ab0f >> join_0049
        subworkflow_0aea >> join_ab0f
        subworkflow_7f49 >> join_ab0f
        subworkflow_2c42 >> join_c2df
        subworkflow_b8e0 >> join_c2df
        fork_9b68 >> subworkflow_2c42
        fork_9b68 >> subworkflow_b8e0
        join_c2df >> subworkflow_e238
        subworkflow_e238 >> join_ab0f
        subworkflow_f4dd >> fork_1366

    return tg
