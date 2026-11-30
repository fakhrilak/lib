# Nama File: lib/genericLoadExcelToHiveSqlGroup.py
# Subworkflow: Generic_Load_Excel_to_Hive SQL

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

PARAM_SPEC = {'genericLoadExcelToHiveSqlGroup': {'JUMLAH_BARIS_HEADER': {'default': '', 'help': 'Parameter ${JUMLAH_BARIS_HEADER}'}, 'LIMIT_NUM_ROWS': {'default': '', 'help': 'Parameter ${LIMIT_NUM_ROWS}'}, 'LIST_INDEX_COLS_USED_IN_EXCEL': {'default': '', 'help': 'Parameter ${LIST_INDEX_COLS_USED_IN_EXCEL}'}, 'LIST_NA_VALUES': {'default': '', 'help': 'Parameter ${LIST_NA_VALUES}'}, 'LIST_TARGET_COLUMN_NAME': {'default': '', 'help': 'Parameter ${LIST_TARGET_COLUMN_NAME}'}, 'LIST_UNPIVOT_INDEX_COLS': {'default': '', 'help': 'Parameter ${LIST_UNPIVOT_INDEX_COLS}'}, 'MODE': {'default': '', 'help': 'Parameter ${MODE}'}, 'NUMBER_ROWS_TO_SKIP_FROM_HEADER_TO_CONTENT': {'default': '', 'help': 'Parameter ${NUMBER_ROWS_TO_SKIP_FROM_HEADER_TO_CONTENT}'}, 'NUMBER_ROWS_TO_SKIP_FROM_TOP_TO_HEADER': {'default': '', 'help': 'Parameter ${NUMBER_ROWS_TO_SKIP_FROM_TOP_TO_HEADER}'}, 'PASSWORDFILE': {'default': '', 'help': 'Parameter ${PASSWORDFILE}'}, 'SHAREPOINT_FILE': {'default': '', 'help': 'Parameter ${SHAREPOINT_FILE}'}, 'SHAREPOINT_FOLDER': {'default': '', 'help': 'Parameter ${SHAREPOINT_FOLDER}'}, 'SHEET_NAME': {'default': '', 'help': 'Parameter ${SHEET_NAME}'}, 'TARGET_TABLE': {'default': '', 'help': 'Parameter ${TARGET_TABLE}'}, 'URL': {'default': '', 'help': 'Parameter ${URL}'}, 'USERNAME': {'default': '', 'help': 'Parameter ${USERNAME}'}}}


def genericLoadExcelToHiveSqlGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'Generic_Load_Excel_to_Hive SQL'."""
    default_params = {'JUMLAH_BARIS_HEADER': '', 'LIMIT_NUM_ROWS': '', 'LIST_INDEX_COLS_USED_IN_EXCEL': '', 'LIST_NA_VALUES': '', 'LIST_TARGET_COLUMN_NAME': '', 'LIST_UNPIVOT_INDEX_COLS': '', 'MODE': '', 'NUMBER_ROWS_TO_SKIP_FROM_HEADER_TO_CONTENT': '', 'NUMBER_ROWS_TO_SKIP_FROM_TOP_TO_HEADER': '', 'PASSWORDFILE': '', 'SHAREPOINT_FILE': '', 'SHAREPOINT_FOLDER': '', 'SHEET_NAME': '', 'TARGET_TABLE': '', 'URL': '', 'USERNAME': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Spark Task untuk node 'shell-3dfb'
        shell_3dfb = CDEJobRunOperator(
            job_name='shell_3dfb-spark-job',
            task_id='shell_3dfb',
            overrides={'spark': {'args': [_sub('${URL}'), _sub('${USERNAME}'), _sub('${PASSWORDFILE}'), _sub('${SHAREPOINT_FOLDER}'), _sub('${SHAREPOINT_FILE}'), _sub('${SHEET_NAME}'), _sub('${NUMBER_ROWS_TO_SKIP_FROM_TOP_TO_HEADER}'), _sub('${JUMLAH_BARIS_HEADER}'), _sub('${NUMBER_ROWS_TO_SKIP_FROM_HEADER_TO_CONTENT}'), _sub('${LIMIT_NUM_ROWS}'), _sub('${LIST_INDEX_COLS_USED_IN_EXCEL}'), _sub('${LIST_NA_VALUES}'), _sub('${LIST_UNPIVOT_INDEX_COLS}'), _sub('${TARGET_TABLE}'), _sub('${LIST_TARGET_COLUMN_NAME}'), _sub('${MODE}')]}},
        )

        Start >> shell_3dfb
        shell_3dfb >> End

    return tg
