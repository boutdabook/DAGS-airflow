# Libraries Airflow
from airflow import DAG
from airflow.models import Variable
from airflow.providers.standard.operators.python import PythonOperator

# Libraries Python
import os, re, json, shutil, avro.schema, avro.datafile, avro.io
from concurrent.futures import ThreadPoolExecutor, as_completed
from google.api_core.exceptions import PreconditionFailed
from pathlib import Path
import datetime as dt
import pandas as pd
from google.cloud import storage


#################### แก้ไขส่วนนี้เพื่อการทำงาน ####################
# Control Process
SOURCE_NAME = 'SaleOut_MDT'         #source folder name
CHUNK_SIZE  = 30000
MAIN_PATH = Variable.get('path_dags', default_var=None)     #airflow variable
SALEOUT_DIR = f"{MAIN_PATH}/{SOURCE_NAME}"   # mounted volume opt/airflow/dags/SaleOut_MDT
SUBFOLDERS  = ['BT', 'GB', 'HP', 'TW']

# Per-file read options (key = sanitized file stem)
# skiprows: skip N rows before the real header (CSV)
# header  : row index of the real header row {'header':  5}(XLS/XLSX, 0-based)
FILE_READ_CONFIG = {
    'HP': {'skiprows': 1},  # HP: row 0 is metadata
    'TW': {'skiprows': 5},  # TW: rows 0-4 are metadata
    'BT': {'col_rename': {'ช่องทางการขาย': 'DISTRIBUTION_CHANNEL'}},  # Thai header → English field name
}

# Avro schema per record_name  (mirrors AVRO_SCHEMA pattern in pipline_mil.py)
# Key: '{file_stem}_{sheet_name}' for xlsx/xls, '{file_stem}' for CSV (both sanitized)
SCHEMA_MAP = {
    # ── BT/BT_DD_MM_YYYY_HH_MM_SS.xlsx ───────────────────────────────
    'BT_Sales_by_Branch': {
        'type': 'record', 'name': 'BT_Sales_by_Branch',
        'fields': [
            {'name': 'VENDOR_ID',          'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME',        'type': ['null', 'string'], 'default': None},
            {'name': 'BRANCH',             'type': ['null', 'string'], 'default': None},
            {'name': 'MTD_LAST_YEAR',      'type': ['null', 'double'], 'default': None},
            {'name': 'MTD_CURRENT_YEAR',   'type': ['null', 'double'], 'default': None},
            {'name': 'MTD__Growth',        'type': ['null', 'string'], 'default': None},
            {'name': 'YTD_LAST_YEAR',      'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_CURRENT_YEAR',   'type': ['null', 'double'], 'default': None},
            {'name': 'YTD__Growth',        'type': ['null', 'string'], 'default': None},
            {'name': 'MTD_LAST_YEAR_QTY',  'type': ['null', 'long'],   'default': None},
            {'name': 'MTD_CURR_YEAR_QTY',  'type': ['null', 'long'],   'default': None},
            {'name': 'MTD_PCT_GROWTH_QTY', 'type': ['null', 'long'],   'default': None},
            {'name': 'YTD_LAST_YEAR_QTY',  'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_CURR_YEAR_QTY',  'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_PCT_GROWTH_QTY', 'type': ['null', 'double'], 'default': None},
            {'name': 'MTD_LAST_YEAR_SQM',  'type': ['null', 'long'],   'default': None},
            {'name': 'MTD_CURR_YEAR_SQM',  'type': ['null', 'long'],   'default': None},
            {'name': 'MTD_PCT_GROWTH_SQM', 'type': ['null', 'long'],   'default': None},
            {'name': 'YTD_LAST_YEAR_SQM',  'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_CURR_YEAR_SQM',  'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_PCT_GROWTH_SQM', 'type': ['null', 'double'], 'default': None},
            {'name': 'START_DATE',         'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',           'type': ['null', 'string'], 'default': None},
        ]
    },
    'BT_Sale_by_branch_detail': {
        'type': 'record', 'name': 'BT_Sale_by_branch_detail',
        'fields': [
            {'name': 'VENDOR_ID',              'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME',            'type': ['null', 'string'], 'default': None},
            {'name': 'YEAR_DATE_ID',           'type': ['null', 'long'],   'default': None},
            {'name': 'MONTH_DATE_ID',          'type': ['null', 'string'], 'default': None},
            {'name': 'BRANCH',                 'type': ['null', 'string'], 'default': None},
            {'name': 'DISTRIBUTION_CHANNEL',   'type': ['null', 'string'], 'default': None},
            {'name': 'ARTICLE_ID',             'type': ['null', 'long'],   'default': None},
            {'name': 'ARTICLE_NAME_TH',        'type': ['null', 'string'], 'default': None},
            {'name': 'BRAND',                  'type': ['null', 'string'], 'default': None},
            {'name': 'FLAG_PROJECT',           'type': ['null', 'string'], 'default': None},
            {'name': 'ITEM_FLAG',              'type': ['null', 'string'], 'default': None},
            {'name': 'MCH3',                   'type': ['null', 'string'], 'default': None},
            {'name': 'MCH2',                   'type': ['null', 'string'], 'default': None},
            {'name': 'NET_INC_TAX',            'type': ['null', 'double'], 'default': None},
            {'name': 'SALE_QTY',               'type': ['null', 'long'],   'default': None},
            {'name': 'SALE_SQM',               'type': ['null', 'double'], 'default': None},
            {'name': 'START_DATE',             'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',               'type': ['null', 'string'], 'default': None},
        ]
    },
    'BT_Sale_by_branch_mch3': {
        'type': 'record', 'name': 'BT_Sale_by_branch_mch3',
        'fields': [
            {'name': 'VENDOR_ID',        'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME',      'type': ['null', 'string'], 'default': None},
            {'name': 'MCH3',             'type': ['null', 'string'], 'default': None},
            {'name': 'BRANCH',           'type': ['null', 'string'], 'default': None},
            {'name': 'MTD_LAST_YEAR',    'type': ['null', 'double'], 'default': None},
            {'name': 'MTD_CURRENT_YEAR', 'type': ['null', 'double'], 'default': None},
            {'name': 'MTD_PCT_GROWTH',   'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_LAST_YEAR',    'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_CURRENT_YEAR', 'type': ['null', 'double'], 'default': None},
            {'name': 'YTD_PCT_GROWTH',   'type': ['null', 'double'], 'default': None},
            {'name': 'START_DATE',       'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',         'type': ['null', 'string'], 'default': None},
        ]
    },
    'BT_Stock_by_branch': {
        'type': 'record', 'name': 'BT_Stock_by_branch',
        'fields': [
            {'name': 'VENDOR_ID',       'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME',     'type': ['null', 'string'], 'default': None},
            {'name': 'BRANCH',          'type': ['null', 'string'], 'default': None},
            {'name': 'MCH3',            'type': ['null', 'string'], 'default': None},
            {'name': 'ARTICLE_ID',      'type': ['null', 'long'],   'default': None},
            {'name': 'ARTICLE_NAME_TH', 'type': ['null', 'string'], 'default': None},
            {'name': 'ITEM_FLAG',       'type': ['null', 'string'], 'default': None},
            {'name': 'UR_QTY',          'type': ['null', 'long'],   'default': None},
            {'name': 'UR_COST_AMT',     'type': ['null', 'double'], 'default': None},
            {'name': 'START_DATE',      'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',        'type': ['null', 'string'], 'default': None},
        ]
    },
    'BT_Stock_aging': {
        'type': 'record', 'name': 'BT_Stock_aging',
        'fields': [
            {'name': 'VENDOR_ID',       'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME',     'type': ['null', 'string'], 'default': None},
            {'name': 'BRANCH',          'type': ['null', 'string'], 'default': None},
            {'name': 'ARTICLE_ID',      'type': ['null', 'long'],   'default': None},
            {'name': 'ARTICLE_NAME_TH', 'type': ['null', 'string'], 'default': None},
            {'name': 'BRAND',           'type': ['null', 'string'], 'default': None},
            {'name': 'MCH3',            'type': ['null', 'string'], 'default': None},
            {'name': 'MCH2',            'type': ['null', 'string'], 'default': None},
            {'name': 'TILE_SIZE',       'type': ['null', 'double'], 'default': None},
            {'name': 'ITEM_FLAG',       'type': ['null', 'string'], 'default': None},
            {'name': 'AGING_TIER',      'type': ['null', 'string'], 'default': None},
            {'name': 'CLASS_STOCK',     'type': ['null', 'string'], 'default': None},
            {'name': 'AGING',           'type': ['null', 'long'],   'default': None},
            {'name': 'UR_AMT',          'type': ['null', 'double'], 'default': None},
            {'name': 'UR_QTY',          'type': ['null', 'long'],   'default': None},
            {'name': 'RESERVE_AMT',     'type': ['null', 'double'], 'default': None},
            {'name': 'RESERVE_QTY',     'type': ['null', 'long'],   'default': None},
            {'name': 'REMAIN_AMT',      'type': ['null', 'double'], 'default': None},
            {'name': 'REMAIN_QTY',      'type': ['null', 'long'],   'default': None},
            {'name': 'START_DATE',      'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',        'type': ['null', 'string'], 'default': None},
        ]
    },
    'BT_Turnover': {
        'type': 'record', 'name': 'BT_Turnover',
        'fields': [
            {'name': 'VENDOR_ID',        'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME',      'type': ['null', 'string'], 'default': None},
            {'name': 'BRANCH',           'type': ['null', 'string'], 'default': None},
            {'name': 'MCH3',             'type': ['null', 'string'], 'default': None},
            {'name': 'UR_COST_AMT',      'type': ['null', 'double'], 'default': None},
            {'name': 'T_O',              'type': ['null', 'double'], 'default': None},
            {'name': 'UR_COST_AMT_DEAD', 'type': ['null', 'double'], 'default': None},
            {'name': '__Dead',           'type': ['null', 'string'], 'default': None},
            {'name': 'T_O_VENDOR',       'type': ['null', 'double'], 'default': None},
            {'name': 'START_DATE',       'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',         'type': ['null', 'string'], 'default': None},
        ]
    },
    'BT_Turnover_Brand': {
        'type': 'record', 'name': 'BT_Turnover_Brand',
        'fields': [
            {'name': 'VENDOR_ID',   'type': ['null', 'long'],   'default': None},
            {'name': 'VENDOR_NAME', 'type': ['null', 'string'], 'default': None},
            {'name': 'MCH3',        'type': ['null', 'string'], 'default': None},
            {'name': 'BRAND',       'type': ['null', 'string'], 'default': None},
            {'name': 'CLASS_STOCK', 'type': ['null', 'string'], 'default': None},
            {'name': 'UR_COST_AMT', 'type': ['null', 'double'], 'default': None},
            {'name': 'T_O',         'type': ['null', 'double'], 'default': None},
            {'name': 'START_DATE',  'type': ['null', 'string'], 'default': None},
            {'name': 'END_DATE',    'type': ['null', 'string'], 'default': None},
        ]
    },

    # ── GB/GB_DD_MM_YYYY.csv ──────────────────────────────────────────
    'GB': {
        'type': 'record', 'name': 'GB',
        'fields': [
            {'name': 'No_',               'type': ['null', 'long'],   'default': None},
            {'name': 'Sale_No_',          'type': ['null', 'string'], 'default': None},
            {'name': 'Sale_Date',         'type': ['null', 'string'], 'default': None},
            {'name': 'Branch_Code',       'type': ['null', 'string'], 'default': None},
            {'name': 'Branch_Name',       'type': ['null', 'string'], 'default': None},
            {'name': 'Branch_Short_Name', 'type': ['null', 'string'], 'default': None},
            {'name': 'Product_Code',      'type': ['null', 'long'],   'default': None},
            {'name': 'Product_Name',      'type': ['null', 'string'], 'default': None},
            {'name': 'Sale_Quantity',     'type': ['null', 'long'],   'default': None},
            {'name': 'Sale_Amount',       'type': ['null', 'string'], 'default': None},
            {'name': 'Type',              'type': ['null', 'string'], 'default': None},
            {'name': 'Reference_No_',     'type': ['null', 'string'], 'default': None},
            {'name': 'Deposit_No_',       'type': ['null', 'string'], 'default': None},
        ]
    },

    # ── HP/HP_DD_MM_YYYY.csv  (skiprows=1) ───────────────────────────
    'HP': {
        'type': 'record', 'name': 'HP',
        'fields': [
            {'name': 'CRDATE',     'type': ['null', 'string'], 'default': None},
            {'name': 'PERIODTYPE', 'type': ['null', 'string'], 'default': None},
            {'name': 'PERIODDATE', 'type': ['null', 'string'], 'default': None},
            {'name': 'VENDORNO',   'type': ['null', 'long'],   'default': None},
            {'name': 'VENDORNAME', 'type': ['null', 'string'], 'default': None},
            {'name': 'SITENO',     'type': ['null', 'string'], 'default': None},
            {'name': 'SITENAME',   'type': ['null', 'string'], 'default': None},
            {'name': 'ITEMNO',     'type': ['null', 'long'],   'default': None},
            {'name': 'MCH3',       'type': ['null', 'string'], 'default': None},
            {'name': 'MCH2DESC',   'type': ['null', 'string'], 'default': None},
            {'name': 'MCH1DESC',   'type': ['null', 'string'], 'default': None},
            {'name': 'ARTNO',      'type': ['null', 'long'],   'default': None},
            {'name': 'ARTDESC',    'type': ['null', 'string'], 'default': None},
            {'name': 'ARTEAN',     'type': ['null', 'string'], 'default': None},
            {'name': 'VDARTNO',    'type': ['null', 'string'], 'default': None},
            {'name': 'VDARTDESC',  'type': ['null', 'string'], 'default': None},
            {'name': 'QTY',        'type': ['null', 'long'],   'default': None},
            {'name': 'VALUE',      'type': ['null', 'double'], 'default': None},
        ]
    },

    # ── TW/TW_DD_MM_YYYY.xls  (skiprows=5) ──────────────────────────
    'TW_ReportSaleSubscription': {
        'type': 'record', 'name': 'TW_ReportSaleSubscription',
        'fields': [
            {'name': 'Store',             'type': ['null', 'string'], 'default': None},
            {'name': 'Cat',               'type': ['null', 'long'],   'default': None},
            {'name': 'Sub_Cat',           'type': ['null', 'long'],   'default': None},
            {'name': 'Brand',             'type': ['null', 'string'], 'default': None},
            {'name': 'SKU',               'type': ['null', 'long'],   'default': None},
            {'name': 'Barcode',           'type': ['null', 'long'],   'default': None},
            {'name': 'Description',       'type': ['null', 'string'], 'default': None},
            {'name': 'Product_Type',      'type': ['null', 'string'], 'default': None},
            {'name': 'Sales_Amount',      'type': ['null', 'double'], 'default': None},
            {'name': 'Sales_Qty',         'type': ['null', 'long'],   'default': None},
            {'name': 'Stock_On_Hand',     'type': ['null', 'double'], 'default': None},
            {'name': 'Stock_On_Order',    'type': ['null', 'long'],   'default': None},
            {'name': 'Last_Sold_Date',    'type': ['null', 'string'], 'default': None},
            {'name': 'Last_Receive_Date', 'type': ['null', 'string'], 'default': None},
        ]
    },
}

# Pre-parse all schemas once at module load (avoids json.dumps + parse on every sheet)
SCHEMA_PARSED = {key: avro.schema.parse(json.dumps(s)) for key, s in SCHEMA_MAP.items()}
#################### แก้ไขส่วนนี้เพื่อการทำงาน ####################

# GCS Configuration - ดึงจาก Airflow Variable
GCS_SERVICE_ACCOUNT_PATH = Variable.get('gcs_service_account', default_var=None)
GCS_BUCKET_NAME          = Variable.get('gcs_bucket_name', default_var=None)
OUTPUT_BASE_DIR          = Variable.get('path_output', default_var=None)


# ─── Helper: column name sanitization ────────────────────────────

def _sanitize_col(col):
    """Convert a column name to an Avro-safe identifier."""
    col = re.sub(r'[^a-zA-Z0-9_]', '_', str(col).strip())
    if not col or col[0].isdigit():
        col = '_' + col
    return col


def sanitize_columns(columns):
    """Sanitize and deduplicate a list of column names."""
    seen = {}
    result = []
    for col in columns:
        name = _sanitize_col(col)
        if name in seen:
            seen[name] += 1
            name = f'{name}_{seen[name]}'
        else:
            seen[name] = 0
        result.append(name)
    return result


# ─── Helper: canonical stem lookup ───────────────────────────────

_RE_DATED_FILE = re.compile(r'^([A-Za-z]+)_\d{2}_\d{2}_\d{4}(_\d{2}_\d{2}_\d{2})?$')

def _canonicalize_stem(sanitized_stem, folder):
    """Return a stable canonical key for FILE_READ_CONFIG / SCHEMA_MAP lookups.
    - {PREFIX}_DD_MM_YYYY[_HH_MM_SS] → prefix (BT, GB, HP, TW)
    - others: returned as-is → exact match for static filenames
    """
    m = _RE_DATED_FILE.match(sanitized_stem)
    if m:
        return m.group(1)
    return sanitized_stem


# ─── Helper: file reading ─────────────────────────────────────────

def iter_sheets(filepath, file_cfg=None):
    """
    Yield (sheet_name, DataFrame) one sheet at a time to minimise peak RAM.
    - CSV  → yields (None, DataFrame)
    - xlsx → yields (sheet_name, DataFrame) for each sheet via ExcelFile
    - xls  → same, with xlrd engine
    dtype=str skips pandas type inference; all coercion is done in prepare_records().
    file_cfg: optional dict from FILE_READ_CONFIG, e.g. {'skiprows': 1} or {'skiprows': 5}
    """
    cfg = file_cfg or {}
    ext = Path(filepath).suffix.lower()
    if ext == '.csv':
        yield None, pd.read_csv(filepath, encoding='utf-8-sig',
                                skiprows=cfg.get('skiprows', None),
                                dtype=str)
    elif ext in ('.xlsx', '.xls'):
        engine   = 'openpyxl' if ext == '.xlsx' else 'xlrd'
        header   = cfg.get('header', 0)
        skiprows = cfg.get('skiprows', None)
        xl = pd.ExcelFile(filepath, engine=engine)
        try:
            for sheet_name in xl.sheet_names:
                yield sheet_name, xl.parse(sheet_name, header=header, skiprows=skiprows,
                                           dtype=str)
        finally:
            xl.close()
    else:
        raise ValueError(f"Unsupported file type: {filepath}")


# ─── Helper: vectorized type conversion ──────────────────────────

def prepare_records(df, avro_schema):
    """
    Vectorized type coercion on a DataFrame chunk before Avro serialization.
    Operates column-by-column using pandas C-level ops instead of Python cell loops.
    Returns a list of dicts with Python-native values (None for nulls).
    """
    df = df.copy()   # avoid SettingWithCopyWarning on iloc slices
    schema_map = {f['name']: f['type'] for f in avro_schema['fields']}

    for col in df.columns:
        if col not in schema_map:
            continue
        ft = schema_map[col]
        expected = ft[1] if isinstance(ft, list) else ft

        if expected == 'string':
            # Keep nulls as NaN (handled below); cast non-null to str
            df[col] = df[col].where(df[col].isna(), df[col].astype(str))

        elif expected in ('int', 'long', 'double'):
            # Strip Excel text-prefix ' and thousand separators, then parse numeric
            s = df[col].astype(str).str.lstrip("'").str.replace(',', '', regex=False)
            numeric = pd.to_numeric(s, errors='coerce')
            # Flag cells that had a value but failed conversion
            bad_mask = numeric.isna() & df[col].notna()
            if bad_mask.any():
                bad_val = df.loc[bad_mask, col].iloc[0]
                raise ValueError(
                    f"Field '{col}': could not convert {bad_val!r} to {expected} — check SCHEMA_MAP type"
                )
            if expected in ('int', 'long'):
                df[col] = numeric.round().astype('Int64')   # nullable integer (pd.NA for nulls)
            else:
                df[col] = numeric                           # float64 (NaN for nulls)

        elif expected == 'boolean':
            df[col] = df[col].astype(bool)

    # Drop extra columns not in schema, then replace NA with None for Avro serialization
    schema_cols = list(schema_map.keys())
    df_out = df[[c for c in schema_cols if c in df.columns]]
    records = df_out.where(df_out.notna(), other=None).to_dict('records')
    # Convert numpy scalars and float NaN to Python-native types for Avro serialization
    for record in records:
        for key, value in record.items():
            if value is None:
                continue
            if hasattr(value, 'item'):
                value = value.item()         # numpy.int64/float64 → Python int/float
                record[key] = value
            if pd.isna(value):              # float('nan') / np.nan → None (Avro null)
                record[key] = None
    return records


# ─── Task 1: generate_config ──────────────────────────────────────

def generate_extraction_config(output_base_dir, airflow_date):
    """
    Create config dict with output directory path and ASATDATE string.
    Mirrors generate_extraction_config() in existing pipelines.
    """
    output_dir = f'{output_base_dir}/{SOURCE_NAME}'
    asatdate   = airflow_date.strftime('%Y%m%d')

    config = {
        'output_dir': output_dir,
        'asatdate':   asatdate,
    }

    print(f"Generated config:")
    print(f"  Output dir : {output_dir}")
    print(f"  ASATDATE   : {asatdate}")

    return config


# ─── Task 2: process_all_folders ─────────────────────────────────

def process_all_folders(saleout_dir, subfolders, chunk_size, output_dir, asatdate):
    """
    Loop through each subfolder in SUBFOLDERS, read every supported file
    (CSV / xlsx / xls), look up Avro schema from SCHEMA_MAP, chunk to CHUNK_SIZE rows,
    and write Avro files locally.

    Returns list of chunk_file dicts (same structure as existing pipelines).
    """
    all_chunk_files = []

    for folder in subfolders:
        folder_path       = os.path.join(saleout_dir, folder)
        folder_output_dir = os.path.join(output_dir, folder)

        if not os.path.isdir(folder_path):
            print(f"Folder not found, skipping: {folder_path}")
            continue

        # Collect supported files (skip temp Excel lock files starting with ~)
        _all_files = [
            f for f in os.listdir(folder_path)
            if Path(f).suffix.lower() in ('.csv', '.xlsx', '.xls')
            and not f.startswith('~')
        ]
        _skipped = [f for f in _all_files if not f.upper().startswith(folder.upper())]
        if _skipped:
            print(f"  Skipped (name must start with '{folder}'): {_skipped}")
        _candidates = [f for f in _all_files if f.upper().startswith(folder.upper())]

        if not _candidates:
            print(f"No supported files in {folder}, skipping")
            continue

        # Pick only the most recently modified file (O(n), faster than sort)
        latest_file = max(_candidates, key=lambda f: os.path.getmtime(os.path.join(folder_path, f)))
        files = [latest_file]

        os.makedirs(folder_output_dir, exist_ok=True)

        print(f"\n{'='*60}")
        print(f"Folder: {folder}  — latest: {latest_file}  (skipped {len(_candidates) - 1} older file(s))")

        for filename in files:
            filepath = os.path.join(folder_path, filename)
            stem     = Path(filepath).stem

            print(f"\n  Reading: {filename}")

            sanitized_stem = re.sub(r'[^a-zA-Z0-9_]', '_', stem)
            canonical_stem = _canonicalize_stem(sanitized_stem, folder)
            file_cfg       = FILE_READ_CONFIG.get(canonical_stem, {})
            for sheet_name, df in iter_sheets(filepath, file_cfg=file_cfg):
                if df.empty:
                    print(f"  Skipping empty sheet: {sheet_name or stem}")
                    continue

                # Rename raw column headers before sanitization (e.g. Thai → English)
                col_rename = file_cfg.get('col_rename', {})
                if col_rename:
                    df.rename(columns=col_rename, inplace=True)

                # Sanitize column names
                df.columns = sanitize_columns(df.columns)

                # Build record name: include sheet name for xlsx/xls
                if sheet_name is not None:
                    sheet_folder = re.sub(r'[^a-zA-Z0-9_]', '_', str(sheet_name).strip())
                    record_name  = f'{canonical_stem}_{sheet_folder}'[:255]
                else:
                    sheet_folder = None
                    record_name  = canonical_stem[:255]

                print(f"  Sheet: {sheet_name or '(csv)'}  Rows: {len(df):,} | Columns: {len(df.columns)}")

                # Look up pre-defined schema (must be defined in SCHEMA_MAP)
                if record_name not in SCHEMA_MAP:
                    raise ValueError(
                        f"No schema defined for '{record_name}' in SCHEMA_MAP. "
                        f"Add an entry to SCHEMA_MAP at the top of the file."
                    )
                avro_schema   = SCHEMA_MAP[record_name]
                schema_parsed = SCHEMA_PARSED[record_name]

                # Local dir and GCS subfolder use sheet name (or canonical stem for CSV)
                avro_base        = sheet_folder if sheet_folder else canonical_stem
                sheet_output_dir = os.path.join(folder_output_dir, avro_base)
                os.makedirs(sheet_output_dir, exist_ok=True)

                # Chunk DataFrame and write Avro files (chunk_id resets per sheet)
                chunk_id = 0
                for start in range(0, len(df), chunk_size):
                    df_chunk = df.iloc[start:start + chunk_size]
                    if df_chunk.empty:
                        continue

                    records = prepare_records(df_chunk, avro_schema)

                    avro_filename = f'{avro_base}_{asatdate}_{chunk_id:03d}.avro'
                    avro_path     = os.path.join(sheet_output_dir, avro_filename)

                    with open(avro_path, 'wb') as out:
                        with avro.datafile.DataFileWriter(
                            out, avro.io.DatumWriter(), schema_parsed
                        ) as writer:
                            for record in records:
                                writer.append(record)

                    print(f"  Chunk {chunk_id}: {avro_filename} ({len(records):,} rows)")

                    all_chunk_files.append({
                        'chunk_id':      chunk_id,
                        'folder':        folder,
                        'record_name':   record_name,
                        'avro_base':     avro_base,
                        'avro_path':     avro_path,
                        'avro_filename': avro_filename,
                        'row_count':     len(records),
                        'is_csv':        sheet_name is None,
                        'source_path':   filepath,
                    })

                    chunk_id += 1

                del df_chunk   # release view before next sheet loads

    print(f"\n=== Summary ===")
    print(f"Total Avro files created: {len(all_chunk_files)}")

    return all_chunk_files


# ─── Task 3: upload_to_gcs ────────────────────────────────────────

def _upload_no_overwrite(storage_client, bucket_name, destination_blob, local_file_path):
    """
    Upload a single file to GCS without overwriting existing files.
    Uses if_generation_match=0 for an atomic conditional upload — no pre-check round-trip.
    Appends _1, _2, _3 ... suffix on PreconditionFailed (blob already exists).
    """
    bucket    = storage_client.bucket(bucket_name)
    path      = os.path.dirname(destination_blob)
    file_name, extension = os.path.splitext(os.path.basename(destination_blob))

    blob_name = destination_blob
    counter   = 1

    while True:
        try:
            bucket.blob(blob_name).upload_from_filename(
                local_file_path, timeout=1800, if_generation_match=0
            )
            break
        except PreconditionFailed:
            new_filename = f'{file_name}_{counter}{extension}'
            blob_name    = f'{path}/{new_filename}' if path else new_filename
            counter     += 1

    print(f"  ✓ gs://{bucket_name}/{blob_name}")
    return blob_name


def upload_chunk_files(
    gcs_service_account_path,
    bucket_name,
    chunk_files,
    asatdate,
    source_name,
):
    """
    Upload Avro chunks to GCS with Hive-style partitioning (no overwrite).
    Format: {source_name}/{folder}/{sheet_name}/ASATDATE={asatdate}/{filename}.avro
    Uses ThreadPoolExecutor(max_workers=4) for parallel uploads.
    """
    if not chunk_files:
        print("No chunk files to upload")
        return []

    storage_client = storage.Client.from_service_account_json(gcs_service_account_path)

    print(f"{'='*60}")
    print(f"Uploading {len(chunk_files)} file(s) to GCS")
    print(f"Bucket   : {bucket_name}")
    print(f"ASATDATE : {asatdate}")

    # Build upload tasks: (gcs_path, local_path, display_label)
    tasks = []
    for chunk_info in chunk_files:
        folder        = chunk_info['folder']
        avro_base     = chunk_info['avro_base']
        local_path    = chunk_info['avro_path']
        avro_filename = chunk_info['avro_filename']
        row_count     = chunk_info['row_count']

        # GCS path:
        #   CSV  → {source_name}/{folder}/ASATDATE={date}/{avro_filename}
        #   XLSX → {source_name}/{folder}/{avro_base}/ASATDATE={date}/{avro_filename}
        if chunk_info.get('is_csv'):
            gcs_path = f'{source_name}/{folder}/ASATDATE={asatdate}/{avro_filename}'
        else:
            gcs_path = f'{source_name}/{folder}/{avro_base}/ASATDATE={asatdate}/{avro_filename}'

        tasks.append((gcs_path, local_path, folder, avro_filename, row_count))

    # Upload in parallel — GCS client is thread-safe
    uploaded_files = []
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {
            executor.submit(_upload_no_overwrite, storage_client, bucket_name, gcs_path, local_path):
                (folder, avro_filename, row_count)
            for gcs_path, local_path, folder, avro_filename, row_count in tasks
        }
        for future in as_completed(futures):
            folder, avro_filename, row_count = futures[future]
            print(f"\n  [{folder}] {avro_filename} ({row_count:,} rows)")
            uploaded_files.append(future.result())

    print(f"\n{'='*60}")
    print(f"Total uploaded: {len(uploaded_files)} file(s)")
    for i, path in enumerate(uploaded_files, 1):
        print(f"  {i}. {path}")

    return uploaded_files


# ─── Task 4: cleanup_output ──────────────────────────────────────

def cleanup_output(output_dir, ti):
    """
    Delete the temp SaleOut_MDT output folder after upload.
    Mirrors cleanup_table_folder() in existing pipelines.
    """
    if output_dir and os.path.exists(output_dir):
        shutil.rmtree(output_dir)
        print(f"✓ Cleaned up: {output_dir}")
    else:
        print(f"Folder not found or already deleted: {output_dir}")


# ─── Task 4: archive_source_files ────────────────────────────────

def archive_source_files(chunk_files):
    """
    Move each processed source file to {source_folder}/archive/ after upload.
    Deduplicates by folder — only one move per subfolder regardless of chunk count.
    """
    if not chunk_files:
        print(f"Skipping archive: no chunk_files")
        return

    seen = {}
    for chunk in chunk_files:
        folder = chunk['folder']
        if folder not in seen:
            seen[folder] = chunk['source_path']

    for folder, src_path in seen.items():
        dest_dir = os.path.join(os.path.dirname(src_path), 'archive')
        os.makedirs(dest_dir, exist_ok=True)
        dest_path = os.path.join(dest_dir, os.path.basename(src_path))
        shutil.copyfile(src_path, dest_path)
        os.remove(src_path)
        print(f"  Archived [{folder}]: {src_path} → {dest_path}")


# ─── DAG definition ───────────────────────────────────────────────

with DAG(
    dag_id='pipline_saleout_mdt',
    schedule=None,   # Manual trigger only
    start_date=dt.datetime(2024, 11, 26),
    catchup=False,
    render_template_as_native_obj=True,
    max_active_runs=1,
    tags=['local', 'gcs', 'avro', 'etl', 'saleout'],
    description='Convert local SaleOut_MDT files (CSV/xlsx/xls) to Avro and upload to GCS',
    default_args={
        'owner': 'airflow',
    },
) as dag:

    # Task 0: Generate config (ASATDATE + output dir)
    config_task = PythonOperator(
        task_id='generate_config',
        python_callable=generate_extraction_config,
        op_kwargs={
            'output_base_dir': OUTPUT_BASE_DIR,
            'airflow_date':    '{{ data_interval_end or logical_date }}',
        },
    )

    # Task 1: Read files, auto-detect schema, write Avro chunks locally
    extract_task = PythonOperator(
        task_id='process_all_folders',
        python_callable=process_all_folders,
        op_kwargs={
            'saleout_dir': SALEOUT_DIR,
            'subfolders':  SUBFOLDERS,
            'chunk_size':  CHUNK_SIZE,
            'output_dir':  '{{ ti.xcom_pull(task_ids="generate_config")["output_dir"] }}',
            'asatdate':    '{{ ti.xcom_pull(task_ids="generate_config")["asatdate"] }}',
        },
    )

    # Task 2: Upload Avro files to GCS (Hive-style partitioning, no overwrite)
    upload_task = PythonOperator(
        task_id='upload_to_gcs',
        python_callable=upload_chunk_files,
        op_kwargs={
            'gcs_service_account_path': GCS_SERVICE_ACCOUNT_PATH,
            'bucket_name':              GCS_BUCKET_NAME,
            'chunk_files':              '{{ ti.xcom_pull(task_ids="process_all_folders") }}',
            'asatdate':                 '{{ ti.xcom_pull(task_ids="generate_config")["asatdate"] }}',
            'source_name':              SOURCE_NAME.lower(),
        },
    )

    # Task 3: Move processed source files to archive
    archive_task = PythonOperator(
        task_id='archive_source_files',
        python_callable=archive_source_files,
        op_kwargs={
            'chunk_files': '{{ ti.xcom_pull(task_ids="process_all_folders") }}',
        },
    )

    # Task 4: Delete local temp folder
    cleanup_task = PythonOperator(
        task_id='cleanup_output',
        python_callable=cleanup_output,
        op_kwargs={
            'output_dir': '{{ ti.xcom_pull(task_ids="generate_config")["output_dir"] }}',
        },
    )

    # Dependencies
    config_task >> extract_task >> upload_task >> archive_task >> cleanup_task
