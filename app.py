import os
import re
import io
import csv
import json
import time
import queue
import ctypes
import socket
import calendar
import zipfile
import threading
import traceback
import zlib
from ftplib import FTP, error_perm
from decimal import Decimal, InvalidOperation
from datetime import datetime, date, timedelta
import tkinter as tk
from tkinter import ttk, messagebox, scrolledtext, filedialog
import pymysql
import sys
from updater import check_for_updates


APP_VERSION = "2.5.1"
CONFIG_LOCAL_FILE = "db_control_config.json"
STAGING_DIR_NAME = "_staging_ftp"
MULTI_ZIP_BATCH_SIZE = 12
MULTI_ZIP_MAX_ROWS = 25000
INSERT_CHUNK_SIZE = 2000
PREFETCH_QUEUE_SIZE = 3

DEFAULT_CONTROL_DB = {
    "host": "",
    "port": 3306,
    "user": "",
    "pass": "",
    "database": ""
}

# Microsoft Fluent 2 Color System (Windows 11 Light Theme)
FLUENT = {
    "canvas": "#F3F3F3",
    "card": "#FFFFFF",
    "card_alt": "#FAFAFA",
    "subtle": "#F5F5F5",
    "subtle_pressed": "#EBEBEB",
    "stroke": "#E5E5E5",
    "stroke_strong": "#D1D1D1",

    "brand": "#0067C0",
    "brand_hover": "#005A9E",
    "brand_pressed": "#004578",
    "brand_tint": "#EBF3FC",
    "brand_fg": "#004E8C",

    "fg": "#242424",
    "fg_muted": "#616161",
    "fg_subtle": "#707070",

    "success": "#107C10",
    "success_tint": "#DFF6DD",
    "success_fg": "#0E700E",

    "warning": "#D83B01",
    "warning_tint": "#FFF4CE",
    "warning_fg": "#835B00",

    "danger": "#C42B1C",
    "danger_hover": "#A82418",
    "danger_tint": "#FDE7E9",
    "danger_fg": "#A4262C",

    "console_bg": "#1E1E1E",
    "console_fg": "#D4D4D4",
}

def resource_path(relative_path):
    """Membaca path aset di folder script (.py) maupun folder ekstrak PyInstaller (.exe)."""
    base_path = getattr(sys, "_MEIPASS", os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(base_path, relative_path)

def _pymysql_connect_compat(**kwargs):
    """Otomatis turun ke charset='utf8' jika server MySQL lama (< 5.5.3) menolak 'utf8mb4'."""
    try:
        return pymysql.connect(**kwargs)
    except pymysql.err.OperationalError as err:
        if err.args and err.args[0] == 1115 and kwargs.get("charset") == "utf8mb4":
            fallback_kwargs = dict(kwargs)
            fallback_kwargs["charset"] = "utf8"
            return pymysql.connect(**fallback_kwargs)
        raise

def _get_ddl_charset_clauses(conn):
    """Mengembalikan klausa Latin-1 untuk database dan tabel baru agar kompatibel dengan program lama."""
    return (
        "CHARACTER SET latin1 COLLATE latin1_swedish_ci",
        "DEFAULT CHARSET=latin1 COLLATE=latin1_swedish_ci",
    )

PREFIX_TOKO_MAP = {
    "H": "T",
    "F": "F",
    "C": "R"
}

STORE_COL_CANDIDATES = ["SHOP", "KODETOKO", "KODE_TOKO", "KDTK", "TOKO"]
STORE_COL_SET_UPPER = set(STORE_COL_CANDIDATES)

DATE_COL_CANDIDATES = [
    "TANGGAL", "TGL", "SOTGL", "TGLSO", "TGL1", "TGL2", "TANGGAL1",
    "POS_DATE", "TGL_TRANS", "TGL_BUKTI",
    "DATE", "DOC_DATE", "TRN_DATE", "TGL_DOC", "TANGGALBA", "TANGGALNRB",
    "TGL_JAM", "TANGGAL_JAM", "JAM_TGL", "DATETIME", "TIMESTAMP", "CREATED_AT", "UPDATED_AT"
]
DATE_COL_SET_UPPER = set(DATE_COL_CANDIDATES)

NON_DATE_COL_KEYWORDS = (
    "time", "jam", "status", "staut", "station", "stock", "stok",
    "store", "toko", "hari", "day", "bln", "bulan", "thn", "tahun"
)

FIXED_COLUMN_TYPES = {
    "cat_cod": "VARCHAR(6)",
    "catcod": "VARCHAR(6)",
    "prdcd": "VARCHAR(8)",
    "plu": "VARCHAR(8)",
    "kodetoko": "VARCHAR(4)",
    "shop": "VARCHAR(4)",
    "toko": "VARCHAR(4)",
    "kode_toko": "VARCHAR(4)",
    "kdtk": "VARCHAR(4)",
    "kd_toko": "VARCHAR(4)",
    "gudang": "VARCHAR(4)",
    "tanggal": "VARCHAR(20)",
    "pos_date": "VARCHAR(20)",
    "tgl": "VARCHAR(20)",
    "sotgl": "VARCHAR(20)",
    "tglso": "VARCHAR(20)",
    "tgl1": "VARCHAR(20)",
    "tgl2": "VARCHAR(20)",
    "tanggal1": "VARCHAR(20)",
    "recid": "VARCHAR(2)",
    "rtype": "VARCHAR(1)",
    "station": "VARCHAR(2)",
    "shift": "VARCHAR(2)",
    "docno": "VARCHAR(10)",
    "bukti_no": "VARCHAR(10)",
    "div": "VARCHAR(2)",
    "divisi": "VARCHAR(2)",
    "kons": "VARCHAR(1)",
    "nik": "VARCHAR(10)",
    "nik_o1": "VARCHAR(10)",
    "nik_o2": "VARCHAR(10)",
    "ptag": "VARCHAR(1)",
    "bkp": "VARCHAR(1)",
    "sub_bkp": "VARCHAR(1)",
    "staut": "VARCHAR(1)",
    "no_struk": "VARCHAR(10)",
    "nottd": "VARCHAR(7)",
    "nonrb": "VARCHAR(7)",
    }


def _is_ddmmyyyy_text_date_column(table_name, column_name):
    table = (table_name or "").strip().lower()
    column = (column_name or "").strip().lower()
    is_dt_table = table == "dt_thnblntgl" or bool(re.fullmatch(r"dt_\d{6}", table))
    is_sb_table = table == "sb_thnbln" or bool(re.fullmatch(r"sb_\d{4}", table))
    return (is_dt_table and column == "tanggal") or (is_sb_table and column == "sotgl")


def _fixed_column_type_for_table(table_name, column_name):
    if _is_ddmmyyyy_text_date_column(table_name, column_name):
        return "VARCHAR(20)"
    return FIXED_COLUMN_TYPES.get((column_name or "").lower())


def _build_column_definition(column_name, sql_type):
    normalized_type = sql_type.strip().upper()
    if normalized_type.startswith(("CHAR", "VARCHAR")):
        constraints = "NOT NULL DEFAULT ''"
    elif normalized_type.startswith((
        "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT",
        "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT",
    )):
        constraints = "NOT NULL DEFAULT 0"
    else:
        constraints = "NULL DEFAULT NULL"
    return f"`{column_name}` {sql_type} {constraints}"


def _non_null_column_defaults(column_rows):
    return {
        row["Field"]: row["Default"]
        for row in column_rows
        if str(row.get("Null") or "").upper() == "NO" and row.get("Default") is not None
    }


PRIMARY_JOIN_KEY_NAMES = {
    "plu", "prdcd", "kode_barang", "kd_barang", "kode_produk", "kd_produk",
    "barcode", "ean", "sku", "artikel", "item_code",
    "docno", "bukti_no", "no_doc", "nodoc", "no_bukti", "nobukti", "no_trans", "notrans",
    "no_struk", "nostruk", "no_faktur", "no_po", "no_nrb", "no_bap", "no_sj",
    "no_inv", "nottd", "no_ttd", "ref_no", "trx_id"
}

SECONDARY_JOIN_KEY_NAMES = {
    "toko", "kdtk", "kode_toko", "kd_toko", "kodetoko", "shop", "store", "cabang", "kode_cabang", "dc",
    "div", "divisi", "dep", "dept", "departemen", "kat", "kategori", "subkat",
    "supp", "supplier", "kode_supp", "kd_supp", "principal", "brand",
    "kasir", "nik", "nip", "nik_o1", "nik_o2", "nik_o3", "user_id", "station", "pos", "shift",
    "tgl", "tanggal", "pos_date", "tgl_trans", "tgl_bukti", "jam", "waktu", "gudang"
}

CONN_LOST_ERRNOS = {1047, 1053, 1927, 2002, 2003, 2006, 2013, 2014, 2048, 2055}

RE_TIME = re.compile(r"^([01]?\d|2[0-3]):([0-5]\d)(?::([0-5]\d)(?:\.\d+)?)?$")
RE_DATE_YMD = re.compile(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})$")
RE_DATE_DMY = re.compile(r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})$")
RE_DATE_DMY_MON = re.compile(r"^(\d{1,2})[-/ ]([A-Za-z]{3})[-/ ](\d{4})$")
RE_DATETIME_YMD = re.compile(
    r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?$"
)
RE_DATETIME_DMY = re.compile(
    r"^(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?$"
)
RE_DATETIME_DMY_MON = re.compile(
    r"^(\d{1,2})[-/ ]([A-Za-z]{3})[-/ ](\d{4})[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?$"
)
MONTH_ABBR_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12
}

RE_INT = re.compile(r"^[+-]?\d+$")
RE_DEC = re.compile(r"^[+-]?(?:\d+\.\d+|\.\d+|\d+)$")

_TIME_PART_RE = re.compile(r"(?:[T\s]+)(\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?$")

def has_non_zero_time(val) -> bool:
    """True hanya jika nilai memiliki komponen waktu selain 00:00:00."""
    if val is None:
        return False
    if isinstance(val, datetime):
        return (val.hour, val.minute, val.second, val.microsecond) != (0, 0, 0, 0)
    s = str(val).strip()
    if len(s) <= 10:
        return False
    m = _TIME_PART_RE.search(s)
    if not m:
        return False
    hh = int(m.group(1))
    mm = int(m.group(2))
    ss = int(m.group(3) or 0)
    return (hh, mm, ss) != (0, 0, 0)

def is_date_column_name(col_name):
    """Mendeteksi kolom tanggal berdasarkan daftar baku maupun pola nama kolom."""
    cl = (col_name or "").strip().lower()
    if not cl:
        return False
    if cl.upper() in DATE_COL_SET_UPPER:
        return True
    if any(bad in cl for bad in NON_DATE_COL_KEYWORDS):
        return False
    return (
        cl.startswith(("tgl", "tanggal", "date", "dt_"))
        or cl.endswith(("tgl", "_tanggal", "tanggal", "_date", "date", "_dt"))
    )


def _is_monthly_partition_table(table_name):
    table = (table_name or "").strip().lower()
    return bool(re.search(r"(?<!\d)\d{4}$", table))


def _is_text_sql_type(sql_type):
    return (sql_type or "").upper().startswith(
        ("CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT")
    )


def _is_monthly_text_date_column(table_name, column_name, sql_type):
    return (
        _is_monthly_partition_table(table_name)
        and is_date_column_name(column_name)
        and _is_text_sql_type(sql_type)
    )


MYSQL_TEXT_DATE_FORMATS = (
    (10, "%%Y-%%m-%%d"), (10, "%%d-%%m-%%Y"),
    (10, "%%Y/%%m/%%d"), (10, "%%d/%%m/%%Y"),
    (10, "%%Y.%%m.%%d"), (10, "%%d.%%m.%%Y"),
    (11, "%%d-%%b-%%Y"), (11, "%%d/%%b/%%Y"), (11, "%%d %%b %%Y"),
)


def _text_date_match_predicate(column_name):
    return " OR ".join(
        f"STR_TO_DATE(LEFT(`{column_name}`, {date_length}), '{date_format}') = %s"
        for date_length, date_format in MYSQL_TEXT_DATE_FORMATS
    )


def _text_date_range_predicate(column_name):
    predicates = [f"LEFT(TRIM(`{column_name}`), 10) BETWEEN %s AND %s"]
    predicates.extend(
        f"STR_TO_DATE(LEFT(TRIM(`{column_name}`), {date_length}), '{date_format}') BETWEEN %s AND %s"
        for date_length, date_format in MYSQL_TEXT_DATE_FORMATS
    )
    return " OR ".join(f"({predicate})" for predicate in predicates)


def _is_empty_or_zero_date(val):
    s = (val or "").strip()
    return (
        not s
        or s.upper() == "NULL"
        or s.startswith(("0000-00-00", "00-00-0000", "00/00/0000", "0000/00/00"))
    )

def is_mysql_conn_lost(err):
    """Mendeteksi apakah exception disebabkan oleh koneksi MySQL atau socket yang terputus."""
    if isinstance(err, (
        pymysql.err.InterfaceError,
        ConnectionError,
        BrokenPipeError,
        ConnectionResetError,
        ConnectionAbortedError,
        TimeoutError,
        socket.timeout
    )):
        return True
    if isinstance(err, pymysql.err.OperationalError):
        errno = err.args[0] if err.args and isinstance(err.args[0], int) else 0
        if errno in CONN_LOST_ERRNOS:
            return True
    msg = str(err).lower()
    return any(tok in msg for tok in (
        "lost connection",
        "gone away",
        "broken pipe",
        "connection reset",
        "timed out",
        "not connected",
        "packet sequence"
    ))


def format_bytes(size_bytes):
    if not size_bytes or size_bytes <= 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB"]
    val = float(size_bytes)
    idx = 0
    while val >= 1024 and idx < len(units) - 1:
        val /= 1024.0
        idx += 1
    return f"{val:,.2f} {units[idx]}" if idx > 0 else f"{int(val)} B"


def load_control_config():
    if os.path.exists(CONFIG_LOCAL_FILE):
        try:
            with open(CONFIG_LOCAL_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return DEFAULT_CONTROL_DB.copy()


def save_control_config(cfg):
    with open(CONFIG_LOCAL_FILE, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=4)


def clean_cell_value(val):
    s = val.strip()
    if len(s) >= 2 and (s[0] == "'" or s[0] == '"') and s[-1] == s[0]:
        while len(s) >= 2 and ((s[0] == "'" and s[-1] == "'") or (s[0] == '"' and s[-1] == '"')):
            s = s[1:-1].strip()
    return s


def parse_archive_filename(filename):
    clean_name = re.sub(r"\.zip$", "", filename.strip(), flags=re.IGNORECASE)
    match = re.match(r"^([HFC])R(\d{6})\.([A-Z0-9]{3})$", clean_name, flags=re.IGNORECASE)
    if not match:
        return None

    prefix_char = match.group(1).upper()
    yymmdd_str = match.group(2)
    suffix_3 = match.group(3).upper()

    toko_prefix = PREFIX_TOKO_MAP.get(prefix_char)
    if not toko_prefix:
        return None

    try:
        tgl_obj = datetime.strptime(yymmdd_str, "%y%m%d").date()
    except ValueError:
        return None

    kode_toko = f"{toko_prefix}{suffix_3}"
    return {
        "kode_toko": kode_toko,
        "tgl_obj": tgl_obj,
        "tgl_str": tgl_obj.strftime("%Y-%m-%d"),
        "yymmdd": tgl_obj.strftime("%y%m%d"),
        "ddmmyy": tgl_obj.strftime("%d%m%y"),
        "yymm": tgl_obj.strftime("%y%m"),
        "mmyy": tgl_obj.strftime("%m%y"),
        "mmdd": tgl_obj.strftime("%m%d"),
        "ddmm": tgl_obj.strftime("%d%m"),
    }


def parse_file_t_filename(filename):
    match = re.fullmatch(r"([A-Z0-9]{4})(\d{4})\.([A-Z0-9]{3})", filename.strip(), flags=re.IGNORECASE)
    if not match:
        return None

    kode_toko, yymm, extension = (part.upper() for part in match.groups())
    if extension != kode_toko[-3:]:
        return None
    try:
        period_start = datetime.strptime(f"{yymm}01", "%y%m%d").date()
    except ValueError:
        return None

    period_end = period_start.replace(day=calendar.monthrange(period_start.year, period_start.month)[1])
    return {
        "kode_toko": kode_toko,
        "tgl_obj": period_start,
        "tgl_str": period_start.strftime("%Y-%m-%d"),
        "yymmdd": period_start.strftime("%y%m%d"),
        "ddmmyy": period_start.strftime("%d%m%y"),
        "yymm": yymm,
        "mmyy": period_start.strftime("%m%y"),
        "mmdd": period_start.strftime("%m%d"),
        "ddmm": period_start.strftime("%d%m"),
        "is_file_t": True,
        "period_end": period_end,
    }


def _is_file_t_rule(rule_name):
    return re.sub(r"\s+", "", str(rule_name or "")).lower() == "filet"


def resolve_pattern(pattern_str, meta):
    res = pattern_str.strip()
    replacements = [
        ("kode_toko", meta.get("kode_toko", "")),
        ("thnblntgl", meta["yymmdd"]),
        ("tglblnthn", meta["ddmmyy"]),
        ("thnbln", meta["yymm"]),
        ("blnthn", meta["mmyy"]),
        ("blntgl", meta["mmdd"]),
        ("tglbln", meta["ddmm"]),
    ]
    for token, val in replacements:
        res = re.sub(token, val, res, flags=re.IGNORECASE)
    return res


def sanitize_identifier(name, fallback="col"):
    clean = re.sub(r"[^a-zA-Z0-9_]", "_", name.strip())
    clean = re.sub(r"_+", "_", clean).strip("_")
    if not clean:
        clean = fallback
    if clean[0].isdigit():
        clean = f"c_{clean}"
    return clean[:60]


def _iter_non_empty_lines(text_stream):
    for line in text_stream:
        if line and line.strip():
            yield line


def parse_delimited_stream(open_stream_fn):
    """Streaming parser hemat memori: membaca baris langsung tanpa menyalin seluruh file di RAM."""
    encodings = ("utf-8-sig", "utf-8", "cp1252", "latin1")
    for enc in encodings:
        stream = None
        text_stream = None
        try:
            stream = open_stream_fn()
            text_stream = io.TextIOWrapper(stream, encoding=enc, errors="strict", newline="")
            line_iter = _iter_non_empty_lines(text_stream)
            first_line = next(line_iter, None)
            if first_line is None:
                return [], []

            delimiters = ("|", ";", ",", "\t")
            best_delim = max(delimiters, key=first_line.count)
            if first_line.count(best_delim) == 0:
                best_delim = "|"

            def _chained_lines():
                yield first_line
                for ln in line_iter:
                    yield ln

            reader = csv.reader(_chained_lines(), delimiter=best_delim)
            raw_header_row = next(reader, None)
            if not raw_header_row:
                return [], []

            seen = {}
            headers = []
            for idx, h in enumerate(raw_header_row):
                col = sanitize_identifier(clean_cell_value(h), fallback=f"col_{idx+1}")
                col_lower = col.lower()
                if col_lower in seen:
                    seen[col_lower] += 1
                    col = f"{col}_{seen[col_lower]}"
                else:
                    seen[col_lower] = 1
                headers.append(col)

            num_cols = len(headers)
            data_rows = []
            for row in reader:
                cleaned_row = [clean_cell_value(cell) for cell in row]
                if not any(cleaned_row):
                    continue
                cur_len = len(cleaned_row)
                if cur_len < num_cols:
                    cleaned_row.extend([""] * (num_cols - cur_len))
                elif cur_len > num_cols:
                    cleaned_row = cleaned_row[:num_cols]
                data_rows.append(cleaned_row)

            return headers, data_rows
        except UnicodeDecodeError:
            continue
        finally:
            try:
                if text_stream is not None:
                    text_stream.detach()
            except Exception:
                pass
            try:
                if stream is not None:
                    stream.close()
            except Exception:
                pass

    raise ValueError("Gagal decode encoding teks file.")


def parse_delimited_bytes(raw_bytes):
    return parse_delimited_stream(lambda: io.BytesIO(raw_bytes))


# =============================================================================
# DETEKSI TIPE DATA & PANJANG KARAKTER PRESISI UNTUK MYSQL
# =============================================================================
_DAYS_IN_MONTH = (0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)


def _is_valid_ymd(y, mo, d):
    if not (1 <= mo <= 12 and 1 <= y <= 9999 and d >= 1):
        return False
    max_d = _DAYS_IN_MONTH[mo]
    if mo == 2 and (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)):
        max_d = 29
    return d <= max_d


def _extract_type_len(sql_type_str):
    m = re.search(r"\((\d+)(?:\s*,\s*(\d+))?\)", sql_type_str)
    if not m:
        return (0, 0)
    p1 = int(m.group(1))
    p2 = int(m.group(2)) if m.group(2) is not None else 0
    return (p1, p2)


def _parse_date_fast(val):
    if _is_empty_or_zero_date(val):
        return None
    v = val.strip()
    m = RE_DATE_YMD.match(v)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        return f"{y:04d}-{mo:02d}-{d:02d}" if _is_valid_ymd(y, mo, d) else None
    m = RE_DATE_DMY.match(v)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        return f"{y:04d}-{mo:02d}-{d:02d}" if _is_valid_ymd(y, mo, d) else None
    m = RE_DATE_DMY_MON.match(v)
    if m:
        d, mon_s, y = int(m.group(1)), m.group(2).lower(), int(m.group(3))
        mo = MONTH_ABBR_MAP.get(mon_s, 0)
        return f"{y:04d}-{mo:02d}-{d:02d}" if _is_valid_ymd(y, mo, d) else None
    return None


def _parse_datetime_fast(val):
    if _is_empty_or_zero_date(val):
        return None
    v = val.strip()
    m = RE_DATETIME_YMD.match(v)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh, mm, ss = int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)
        if _is_valid_ymd(y, mo, d) and 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59:
            return f"{y:04d}-{mo:02d}-{d:02d} {hh:02d}:{mm:02d}:{ss:02d}"
        return None
    m = RE_DATETIME_DMY.match(v)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh, mm, ss = int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)
        if _is_valid_ymd(y, mo, d) and 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59:
            return f"{y:04d}-{mo:02d}-{d:02d} {hh:02d}:{mm:02d}:{ss:02d}"
        return None
    m = RE_DATETIME_DMY_MON.match(v)
    if m:
        d, mon_s, y = int(m.group(1)), m.group(2).lower(), int(m.group(3))
        mo = MONTH_ABBR_MAP.get(mon_s, 0)
        hh, mm, ss = int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)
        if _is_valid_ymd(y, mo, d) and 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 59:
            return f"{y:04d}-{mo:02d}-{d:02d} {hh:02d}:{mm:02d}:{ss:02d}"
        return None
    return None


def _replacement_date_key(value, sql_type):
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    if _is_text_sql_type(sql_type):
        parsed = _parse_date_fast(raw)
        if parsed is None:
            parsed_dt = _parse_datetime_fast(raw)
            parsed = parsed_dt[:10] if parsed_dt else None
        return parsed
    return raw[:10]


def _parse_time_fast(val):
    m = RE_TIME.match(val)
    if not m:
        return None
    hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)
    return f"{hh:02d}:{mm:02d}:{ss:02d}"


def _try_parse_date(val):
    res = _parse_date_fast(val)
    if res is None:
        raise ValueError("Not a date")
    return res


def _try_parse_datetime(val):
    res = _parse_datetime_fast(val)
    if res is None:
        raise ValueError("Not a datetime")
    return res


def _try_parse_time(val):
    res = _parse_time_fast(val)
    if res is None:
        raise ValueError("Not a time")
    return res


def _varchar_bucket(max_len):
    if max_len <= 4:
        return "VARCHAR(4)"
    if max_len <= 12:
        return "VARCHAR(12)"
    if max_len <= 30:
        return "VARCHAR(50)"
    if max_len <= 100:
        return "VARCHAR(150)"
    if max_len <= 255:
        return "VARCHAR(255)"
    return "TEXT"


def infer_column_sql_types(cols, rows, table_name=None):
    """Menentukan tipe kolom presisi (single-pass tanpa exception loop) & bedakan DATE vs DATETIME."""
    inferred = {}
    num_cols = len(cols)

    for c_idx in range(num_cols):
        col_name = cols[c_idx]
        fixed_t = _fixed_column_type_for_table(table_name, col_name)

        # Kolom baku non-DATE langsung pakai tipe tetap tanpa memindai baris
        if fixed_t and fixed_t != "DATE":
            inferred[col_name] = (fixed_t, False)
            continue

        # Kolom baku bertipe DATE: cek apakah ada nilai mengandung jam != 00:00:00
        if fixed_t == "DATE":
            has_any = False
            has_time_part = False
            all_valid_dt = True
            for r in rows:
                if c_idx >= len(r):
                    continue
                v = (r[c_idx] or "").strip()
                if _is_empty_or_zero_date(v):
                    continue
                has_any = True
                if _parse_date_fast(v) is not None:
                    continue
                if _parse_datetime_fast(v) is not None:
                    if has_non_zero_time(v):
                        has_time_part = True
                        break
                else:
                    all_valid_dt = False
                    break
            if has_any and all_valid_dt and has_time_part:
                inferred[col_name] = ("DATETIME", False)
            else:
                inferred[col_name] = ("DATE", not has_any)
            continue

        has_any = False
        can_date = True
        can_dt = True
        has_any_time = False
        can_time = True
        can_int = True
        has_int_init = False
        min_int = 0
        max_int = 0
        can_dec = True
        max_int_digits = 1
        max_scale = 0
        max_len = 0

        for r in rows:
            if c_idx >= len(r):
                continue
            v = (r[c_idx] or "").strip()
            if _is_empty_or_zero_date(v):
                continue

            if not has_any:
                has_any = True
            vlen = len(v)
            if vlen > max_len:
                max_len = vlen

            if can_date and _parse_date_fast(v) is None:
                can_date = False

            if can_dt:
                if _parse_datetime_fast(v) is not None:
                    if not has_any_time and has_non_zero_time(v):
                        has_any_time = True
                elif _parse_date_fast(v) is None:
                    can_dt = False

            if can_time and not RE_TIME.match(v):
                can_time = False

            if can_int:
                if not RE_INT.match(v):
                    can_int = False
                else:
                    digits_only = v.lstrip("+-")
                    if len(digits_only) > 1 and digits_only.startswith("0"):
                        can_int = False
                    else:
                        iv = int(v)
                        if not has_int_init:
                            min_int = iv
                            max_int = iv
                            has_int_init = True
                        else:
                            if iv < min_int:
                                min_int = iv
                            if iv > max_int:
                                max_int = iv

            if can_dec:
                if not RE_DEC.match(v):
                    can_dec = False
                else:
                    clean_v = v[1:] if v[0] in "+-" else v
                    if "." in clean_v:
                        ip, fp = clean_v.split(".", 1)
                        if len(ip) > max_int_digits:
                            max_int_digits = len(ip)
                        if len(fp) > max_scale:
                            max_scale = len(fp)
                    else:
                        if len(clean_v) > max_int_digits:
                            max_int_digits = len(clean_v)

        if not has_any:
            inferred[col_name] = ("DATE" if is_date_column_name(col_name) else "VARCHAR(30)", True)
        elif can_date:
            inferred[col_name] = ("DATE", False)
        elif can_dt:
            inferred[col_name] = ("DATETIME" if has_any_time else "DATE", False)
        elif can_time:
            inferred[col_name] = ("TIME", False)
        elif can_int:
            if min_int >= 0:
                inferred[col_name] = ("INT UNSIGNED" if max_int <= 2147483647 else "BIGINT UNSIGNED", False)
            else:
                inferred[col_name] = ("INT" if (-2147483648 <= min_int and max_int <= 2147483647) else "BIGINT", False)
        elif can_dec:
            scale = max(max_scale, 2)
            prec = min(max(max_int_digits + scale + 2, 14), 38)
            inferred[col_name] = (f"DECIMAL({prec},{scale})", False)
        else:
            inferred[col_name] = (_varchar_bucket(max_len), False)

    return inferred


def resolve_wider_sql_type(existing_type, new_type, is_new_empty=False):
    """Hanya mengembalikan tipe baru jika kapasitas kolom di DB benar-benar kurang."""
    if is_new_empty:
        return None

    ex = re.sub(r"^(TINYINT|SMALLINT|MEDIUMINT|INT|INTEGER|BIGINT)\(\d+\)", r"\1", existing_type.upper().strip())
    nw = re.sub(r"^(TINYINT|SMALLINT|MEDIUMINT|INT|INTEGER|BIGINT)\(\d+\)", r"\1", new_type.upper().strip())

    if ex == nw or ex == "TEXT":
        return None

    if nw == "TEXT":
        return "TEXT"

    if ex.startswith("VARCHAR") and nw.startswith("VARCHAR"):
        ex_len = _extract_type_len(ex)[0]
        nw_len = _extract_type_len(nw)[0]
        return f"VARCHAR({nw_len})" if nw_len > ex_len else None

    if ex.startswith("CHAR") and nw.startswith(("CHAR", "VARCHAR")):
        ex_len = _extract_type_len(ex)[0]
        nw_len = _extract_type_len(nw)[0]
        return f"VARCHAR({max(ex_len, nw_len)})" if nw_len > ex_len else None

    if ex == "DATE" and nw == "DATETIME":
        return "DATETIME"

    if ex in ("DATE", "DATETIME", "TIME") and nw in ("DATE", "DATETIME", "TIME"):
        return None

    def num_rank(t):
        if t.startswith("TINYINT"):
            return 1
        if t.startswith("SMALLINT"):
            return 2
        if t.startswith("MEDIUMINT"):
            return 3
        if t.startswith(("INT", "INTEGER")):
            return 4
        if t.startswith("BIGINT"):
            return 5
        if t.startswith("DECIMAL"):
            return 6
        if t.startswith(("DOUBLE", "FLOAT")):
            return 7
        return 0

    ex_nr = num_rank(ex)
    nw_nr = num_rank(nw)

    if ex_nr > 0 and nw_nr > 0:
        if ex.startswith("DECIMAL") and nw.startswith("DECIMAL"):
            ep, es = _extract_type_len(ex)
            np, ns = _extract_type_len(nw)
            mp, ms = max(ep, np), max(es, ns)
            return f"DECIMAL({mp},{ms})" if (mp > ep or ms > es) else None

        ex_uns = "UNSIGNED" in ex
        nw_uns = "UNSIGNED" in nw

        if ex_uns and not nw_uns:
            promote_signed = {1: "SMALLINT", 2: "INT", 3: "INT", 4: "BIGINT", 5: "DECIMAL(22,0)"}
            return promote_signed.get(ex_nr, "BIGINT")

        if nw_nr > ex_nr:
            return nw
        return None

    if (ex_nr > 0 or ex in ("DATE", "DATETIME", "TIME")) and nw.startswith("VARCHAR"):
        nw_len = max(_extract_type_len(nw)[0], 30)
        return f"VARCHAR({nw_len})"

    return None


def normalize_rows_accurate(rows, insert_cols, col_types, column_defaults=None):
    """
    Konversi baris cepat sekaligus mendeteksi potensi pemotongan string / ketidakcocokan tipe
    agar data tetap 100% akurat (tidak diam-diam terpotong atau berubah NULL).
    Mengembalikan (norm_rows, widen_needs, bad_cell_stats).
    """
    converters = []
    for col in insert_cols:
        ctype = col_types.get(col, "VARCHAR(50)").upper()
        if ctype.startswith(("TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT")):
            is_uns = "UNSIGNED" in ctype
            if ctype.startswith("BIGINT"):
                lo, hi = (0, 18446744073709551615) if is_uns else (-9223372036854775808, 9223372036854775807)
                is_big = True
            else:
                lo, hi = (0, 4294967295) if is_uns else (-2147483648, 2147483647)
                is_big = False
            converters.append((col, "int", (lo, hi, is_big, is_uns)))
        elif ctype.startswith("DECIMAL"):
            prec, scale = _extract_type_len(ctype)
            converters.append((col, "dec", (prec or 18, scale)))
        elif ctype.startswith(("DOUBLE", "FLOAT")):
            converters.append((col, "float", 0))
        elif ctype.startswith("TIME"):
            converters.append((col, "time", 0))
        elif ctype == "DATE":
            converters.append((col, "date", 0))
        elif ctype.startswith("DATETIME"):
            converters.append((col, "dt", 0))
        elif ctype.startswith(("VARCHAR", "CHAR")):
            m = re.search(r"\((\d+)\)", ctype)
            max_len = int(m.group(1)) if m else 255
            converters.append((col, "str", max_len))
        else:
            converters.append((col, "text", 0))

    norm_rows = []
    widen_needs = {}      # {col_name: candidate_wider_sql_type}
    bad_cell_stats = {}   # {col_name: [count, sample_raw, kind]}

    def _suggest_widen(col_name, cand_type):
        prev = widen_needs.get(col_name)
        if not prev:
            widen_needs[col_name] = cand_type
        else:
            merged = resolve_wider_sql_type(prev, cand_type)
            if merged:
                widen_needs[col_name] = merged

    def _record_bad(col_name, raw_val, kind_lbl):
        st = bad_cell_stats.get(col_name)
        if st is None:
            bad_cell_stats[col_name] = [1, raw_val[:60], kind_lbl]
        else:
            st[0] += 1

    for row in rows:
        out = []
        row_len = len(row)
        for idx, (col, kind, param) in enumerate(converters):
            raw = row[idx].strip() if idx < row_len else ""
            if raw == "" or raw.upper() == "NULL":
                out.append(column_defaults[col] if column_defaults and col in column_defaults else None)
                continue

            if kind == "str":
                if len(raw) > param:
                    _suggest_widen(col, _varchar_bucket(len(raw)))
                out.append(raw)
            elif kind == "text":
                out.append(raw)
            elif kind == "int":
                if RE_INT.match(raw):
                    digits_only = raw.lstrip("+-")
                    if len(digits_only) > 1 and digits_only.startswith("0") and col.lower() not in FIXED_COLUMN_TYPES:
                        _suggest_widen(col, _varchar_bucket(max(len(raw), 30)))
                        out.append(raw)
                    else:
                        iv = int(raw)
                        lo, hi, is_big, _ = param
                        if lo <= iv <= hi:
                            out.append(iv)
                        else:
                            if not is_big and (-9223372036854775808 <= iv <= 9223372036854775807):
                                _suggest_widen(col, "BIGINT")
                            else:
                                _suggest_widen(col, _varchar_bucket(max(len(raw), 30)))
                            out.append(iv)
                elif RE_DEC.match(raw):
                    clean_v = raw[1:] if raw[0] in "+-" else raw
                    ip, fp = clean_v.split(".", 1) if "." in clean_v else (clean_v, "")
                    sc = max(len(fp), 2)
                    pr = min(max(len(ip) + sc + 2, 16), 38)
                    _suggest_widen(col, f"DECIMAL({pr},{sc})")
                    out.append(raw)
                else:
                    _suggest_widen(col, _varchar_bucket(max(len(raw), 30)))
                    out.append(raw)
            elif kind == "dec":
                if RE_DEC.match(raw):
                    clean_v = raw[1:] if raw[0] in "+-" else raw
                    ip, fp = clean_v.split(".", 1) if "." in clean_v else (clean_v, "")
                    ex_p, ex_s = param
                    need_s = len(fp)
                    need_i = len(ip)
                    if need_s > ex_s or (need_i + max(need_s, ex_s)) > ex_p:
                        new_s = max(ex_s, need_s)
                        new_p = min(max(ex_p, need_i + new_s + 2), 38)
                        _suggest_widen(col, f"DECIMAL({new_p},{new_s})")
                    out.append(raw)
                else:
                    _suggest_widen(col, _varchar_bucket(max(len(raw), 30)))
                    out.append(raw)
            elif kind == "float":
                if RE_DEC.match(raw):
                    out.append(raw)
                else:
                    _suggest_widen(col, _varchar_bucket(max(len(raw), 30)))
                    out.append(raw)
            elif kind == "time":
                parsed_t = _parse_time_fast(raw)
                if parsed_t is not None:
                    out.append(parsed_t)
                else:
                    _record_bad(col, raw, "TIME")
                    out.append(None)
            elif kind == "date":
                parsed_d = _parse_date_fast(raw)
                if parsed_d is not None:
                    out.append(parsed_d)
                else:
                    parsed_dt = _parse_datetime_fast(raw)
                    if parsed_dt is not None:
                        if has_non_zero_time(raw):
                            _suggest_widen(col, "DATETIME")
                        out.append(parsed_dt[:10])
                    else:
                        _record_bad(col, raw, "DATE")
                        out.append(None)
            elif kind == "dt":
                parsed_dt = _parse_datetime_fast(raw)
                if parsed_dt is not None:
                    out.append(parsed_dt)
                else:
                    parsed_d = _parse_date_fast(raw)
                    if parsed_d is not None:
                        out.append(f"{parsed_d} 00:00:00")
                    else:
                        _record_bad(col, raw, "DATETIME")
                        out.append(None)

        norm_rows.append(out)

    return norm_rows, widen_needs, bad_cell_stats


def build_fast_row_normalizer(insert_cols, col_types):
    """Kompatibilitas pemanggil tunggal: mengembalikan fungsi konverter baris."""
    def _convert_all(rows):
        norm_rows, _, _ = normalize_rows_accurate(rows, insert_cols, col_types)
        return norm_rows
    return _convert_all


def infer_locked_column_defs(cols, rows, table_name=None):
    """Menentukan tipe kolom dengan margin aman saat pertama kali mengunci skema."""
    raw_inferred = infer_column_sql_types(cols, rows, table_name)
    locked_defs = []
    for c in cols:
        fixed_t = _fixed_column_type_for_table(table_name, c)
        sql_t, _ = raw_inferred.get(c, ("VARCHAR(50)", True))
        if fixed_t == "DATE" and sql_t == "DATETIME":
            locked_defs.append([c, "DATETIME"])
            continue
        if fixed_t:
            locked_defs.append([c, fixed_t])
            continue
        if sql_t in ("VARCHAR(4)", "VARCHAR(12)"):
            sql_t = "VARCHAR(15)"
        elif sql_t == "INT UNSIGNED":
            sql_t = "INT"
        elif sql_t == "BIGINT UNSIGNED":
            sql_t = "BIGINT"
        locked_defs.append([c, sql_t])
    return locked_defs

# =============================================================================
# SNAPSHOT HELPER (LOKAL & FTP)
# =============================================================================
def _file_crc32(path):
    crc_value = 0
    with open(path, "rb") as fp:
        for chunk in iter(lambda: fp.read(1024 * 1024), b""):
            crc_value = zlib.crc32(chunk, crc_value)
    return crc_value & 0xFFFFFFFF


def scan_local_snapshot(base_dir):
    """Mengambil snapshot arsip ZIP dan file T valid dari folder lokal."""
    snap = {}
    if not os.path.isdir(base_dir):
        raise FileNotFoundError(f"Direktori tidak ditemukan: {base_dir}")
    with os.scandir(base_dir) as it:
        for entry in it:
            if not entry.is_file():
                continue
            bname = entry.name
            if not parse_archive_filename(bname) and not parse_file_t_filename(bname):
                continue
            try:
                st = entry.stat()
                mtime_token = str(int(st.st_mtime_ns))
                if parse_file_t_filename(bname):
                    mtime_token = f"{mtime_token}:{_file_crc32(entry.path)}"
                snap[bname] = (int(st.st_size), mtime_token)
            except OSError:
                continue
    return snap


def scan_ftp_snapshot(ftp, directory):
    """Mengambil snapshot {nama_file: (ukuran_byte, mtime_token)} dalam 1 perintah jaringan (MLSD / LIST)."""
    ftp.cwd(directory)
    snap = {}

    try:
        for name, facts in ftp.mlsd():
            ftype = (facts.get("type") or "").lower()
            if ftype and ftype != "file":
                continue
            bname = os.path.basename(name)
            if not parse_archive_filename(bname):
                continue
            fsize = int(facts.get("size") or 0)
            fmtime = str(facts.get("modify") or "")
            snap[bname] = (fsize, fmtime)
        return snap
    except error_perm:
        pass
    except Exception:
        snap.clear()

    lines = []
    ftp.retrlines("LIST", lines.append)
    for line in lines:
        s = line.strip()
        if not s or s.startswith("d") or s.lower().startswith("total "):
            continue
        parts = s.split(None, 8)
        if len(parts) >= 9 and parts[5].lower() in MONTH_ABBR_MAP:
            bname = os.path.basename(parts[8].strip())
            if parse_archive_filename(bname):
                fsize = int(parts[4]) if parts[4].isdigit() else 0
                fmtime = f"{parts[5]}_{parts[6]}_{parts[7]}"
                snap[bname] = (fsize, fmtime)
            continue

        parts_win = s.split(None, 3)
        if len(parts_win) == 4 and "<DIR>" not in parts_win[2].upper():
            bname = os.path.basename(parts_win[3].strip())
            if parse_archive_filename(bname):
                fsize = int(parts_win[2]) if parts_win[2].isdigit() else 0
                fmtime = f"{parts_win[0]}_{parts_win[1]}"
                snap[bname] = (fsize, fmtime)

    return snap


# =============================================================================
# KOMPONEN FLUENT 2 (BUTTON, STAT CARD & CALENDAR PICKER)
# =============================================================================
class FluentButton(tk.Button):
    def __init__(self, parent, text, command=None, variant="secondary", width=None, **kwargs):
        styles = {
            "primary": (FLUENT["brand"], "#FFFFFF", FLUENT["brand_hover"], FLUENT["brand"]),
            "secondary": ("#E9EDF2", FLUENT["fg"], "#DCE2EA", "#C8D0DA"),
            "subtle": (FLUENT["brand_tint"], FLUENT["brand_fg"], "#DCEBFA", "#C2DDF8"),
            "success": (FLUENT["success_tint"], FLUENT["success_fg"], "#CEECCB", "#A7E3A5"),
            "danger": (FLUENT["danger"], "#FFFFFF", FLUENT["danger_hover"], FLUENT["danger"]),
            "danger_subtle": (FLUENT["danger_tint"], FLUENT["danger_fg"], "#FAD4D8", "#F1BBBC"),
        }
        bg, fg, hover_bg, border_col = styles.get(variant, styles["secondary"])
        self._default_bg = bg
        self._hover_bg = hover_bg

        cfg = dict(
            text=text,
            command=command,
            bg=bg,
            fg=fg,
            activebackground=hover_bg,
            activeforeground=fg,
            disabledforeground="#F3F3F3" if variant in ("primary", "danger") else "#8A8A8A",
            relief="flat",
            bd=0,
            highlightthickness=1,
            highlightbackground=border_col,
            highlightcolor=FLUENT["brand"],
            padx=12,
            pady=5,
            font=("Segoe UI", 9, "bold" if variant in ("primary", "danger") else "normal"),
            cursor="hand2",
        )
        if width:
            cfg["width"] = width
        cfg.update(kwargs)
        super().__init__(parent, **cfg)
        self.bind("<Enter>", self._on_enter)
        self.bind("<Leave>", self._on_leave)

    def _on_enter(self, _e):
        if str(self["state"]) != "disabled":
            self.configure(bg=self._hover_bg)

    def _on_leave(self, _e):
        if str(self["state"]) != "disabled":
            self.configure(bg=self._default_bg)


class FluentStripedProgressbar(tk.Canvas):
    """Progress bar bergaya Fluent dengan efek garis diagonal (stripe) animasi saat berjalan."""
    def __init__(self, parent, height=14, maximum=100, value=0):
        super().__init__(
            parent,
            height=height,
            bg="#E2E7EE",
            bd=0,
            highlightthickness=1,
            highlightbackground=FLUENT["stroke_strong"]
        )
        self._maximum = float(maximum) if maximum else 100.0
        self._value = float(value)
        self._stripe_offset = 0
        self._animating = False
        self.bind("<Configure>", lambda _e: self._redraw())

    def configure(self, cnf=None, **kwargs):
        if "maximum" in kwargs:
            val = float(kwargs.pop("maximum"))
            self._maximum = val if val > 0 else 1.0
        if "value" in kwargs:
            self._value = float(kwargs.pop("value"))
        if kwargs or cnf:
            super().configure(cnf or {}, **kwargs)
        self._redraw()
        self._ensure_animation()

    config = configure

    def _ensure_animation(self):
        if 0 < self._value < self._maximum and not self._animating:
            self._animating = True
            self.after(55, self._animate_tick)

    def _animate_tick(self):
        if not (0 < self._value < self._maximum):
            self._animating = False
            self._redraw()
            return
        self._stripe_offset = (self._stripe_offset + 2) % 20
        self._redraw()
        self.after(55, self._animate_tick)

    def _redraw(self):
        self.delete("all")
        w = self.winfo_width()
        h = self.winfo_height()
        if w <= 2 or h <= 2:
            return

        ratio = min(max(self._value / self._maximum, 0.0), 1.0) if self._maximum > 0 else 0.0
        fill_w = int(w * ratio)
        if fill_w <= 0:
            return

        self.create_rectangle(0, 0, fill_w, h, fill=FLUENT["brand"], outline="")

        stripe_w = 10
        step = 20
        x = -h - step + self._stripe_offset
        while x < fill_w + h:
            self.create_polygon(
                x, h,
                x + stripe_w, h,
                x + stripe_w + h, 0,
                x + h, 0,
                fill="#2B88D8",
                outline=""
            )
            x += step

        if fill_w < w:
            self.create_rectangle(fill_w, 0, w, h, fill="#E2E7EE", outline="")


class FluentStatCard(tk.Frame):
    """Kartu KPI ringkas bergaya Fluent 2 untuk tata letak 2x2."""
    def __init__(self, parent, title, subtitle, text_var, accent_color):
        super().__init__(
            parent,
            bg=FLUENT["card"],
            highlightbackground=FLUENT["stroke"],
            highlightthickness=1
        )
        accent_bar = tk.Frame(self, bg=accent_color, width=4)
        accent_bar.pack(side="left", fill="y")

        body = tk.Frame(self, bg=FLUENT["card"], padx=10, pady=5)
        body.pack(side="left", fill="both", expand=True)

        tk.Label(
            body, text=title, bg=FLUENT["card"], fg=FLUENT["fg_muted"],
            font=("Segoe UI", 8, "bold")
        ).pack(anchor="w")

        tk.Label(
            body, textvariable=text_var, bg=FLUENT["card"], fg=FLUENT["fg"],
            font=("Segoe UI", 14, "bold")
        ).pack(anchor="w")

        tk.Label(
            body, text=subtitle, bg=FLUENT["card"], fg=FLUENT["fg_subtle"],
            font=("Segoe UI", 8)
        ).pack(anchor="w")


class DatePickerPopup(tk.Toplevel):
    def __init__(self, parent, target_entry, on_select_callback=None):
        super().__init__(parent)
        self.target_entry = target_entry
        self.on_select_callback = on_select_callback
        self.title("Pilih Tanggal")
        self.configure(bg=FLUENT["card"], highlightbackground=FLUENT["stroke_strong"], highlightthickness=1)
        self.resizable(False, False)
        self.transient(parent)
        self.grab_set()

        try:
            cur_dt = datetime.strptime(target_entry.get().strip(), "%Y-%m-%d").date()
        except Exception:
            cur_dt = date.today() - timedelta(days=1)

        self.sel_year = cur_dt.year
        self.sel_month = cur_dt.month

        self._build_calendar_ui()
        self._render_days()

        x = target_entry.winfo_rootx()
        y = target_entry.winfo_rooty() + target_entry.winfo_height() + 4
        self.geometry(f"+{x}+{y}")

    def _build_calendar_ui(self):
        nav = tk.Frame(self, bg=FLUENT["card"], padx=10, pady=8)
        nav.pack(fill="x")

        FluentButton(nav, text="‹", width=3, variant="secondary", pady=2, padx=4, command=self._prev_month).pack(side="left")
        self.lbl_month_year = tk.Label(
            nav, text="", font=("Segoe UI", 9, "bold"),
            bg=FLUENT["card"], fg=FLUENT["fg"], width=18
        )
        self.lbl_month_year.pack(side="left", expand=True)
        FluentButton(nav, text="›", width=3, variant="secondary", pady=2, padx=4, command=self._next_month).pack(side="right")

        tk.Frame(self, bg=FLUENT["stroke"], height=1).pack(fill="x")

        self.grid_frame = tk.Frame(self, bg=FLUENT["card"], padx=10, pady=6)
        self.grid_frame.pack()

        days_hdr = ["Sen", "Sel", "Rab", "Kam", "Jum", "Sab", "Min"]
        for c, dname in enumerate(days_hdr):
            tk.Label(
                self.grid_frame, text=dname, font=("Segoe UI", 8, "bold"),
                bg=FLUENT["card"], fg=FLUENT["brand"] if c < 5 else FLUENT["danger"], width=4
            ).grid(row=0, column=c, pady=3)

        self.day_buttons = []
        for r in range(1, 7):
            row_btns = []
            for c in range(7):
                btn = tk.Button(
                    self.grid_frame, text="", width=3, relief="flat", bd=0,
                    bg=FLUENT["card"], font=("Segoe UI", 9), cursor="hand2"
                )
                btn.grid(row=r, column=c, padx=1, pady=1)
                row_btns.append(btn)
            self.day_buttons.append(row_btns)

        tk.Frame(self, bg=FLUENT["stroke"], height=1).pack(fill="x")

        footer = tk.Frame(self, bg=FLUENT["card_alt"], padx=10, pady=7)
        footer.pack(fill="x")
        FluentButton(footer, text="Kemarin (H-1)", variant="subtle", pady=3, padx=8, command=self._pick_yesterday).pack(side="left")
        FluentButton(footer, text="Hari Ini", variant="secondary", pady=3, padx=8, command=self._pick_today).pack(side="right")

    def _render_days(self):
        month_names = [
            "", "Januari", "Februari", "Maret", "April", "Mei", "Juni",
            "Juli", "Agustus", "September", "Oktober", "November", "Desember"
        ]
        self.lbl_month_year.configure(text=f"{month_names[self.sel_month]} {self.sel_year}")
        cal = calendar.monthcalendar(self.sel_year, self.sel_month)

        for r in range(6):
            for c in range(7):
                btn = self.day_buttons[r][c]
                if r < len(cal) and cal[r][c] != 0:
                    day_num = cal[r][c]
                    btn.configure(
                        text=str(day_num),
                        state="normal",
                        bg=FLUENT["subtle"] if c < 5 else FLUENT["danger_tint"],
                        fg=FLUENT["fg"] if c < 5 else FLUENT["danger_fg"],
                        command=lambda d=day_num: self._choose_day(d)
                    )
                else:
                    btn.configure(text="", state="disabled", bg=FLUENT["card"])

    def _prev_month(self):
        if self.sel_month == 1:
            self.sel_month = 12
            self.sel_year -= 1
        else:
            self.sel_month -= 1
        self._render_days()

    def _next_month(self):
        if self.sel_month == 12:
            self.sel_month = 1
            self.sel_year += 1
        else:
            self.sel_month += 1
        self._render_days()

    def _choose_day(self, day_num):
        chosen = date(self.sel_year, self.sel_month, day_num).strftime("%Y-%m-%d")
        self.target_entry.delete(0, "end")
        self.target_entry.insert(0, chosen)
        if self.on_select_callback:
            self.on_select_callback(chosen)
        self.destroy()

    def _pick_yesterday(self):
        d = date.today() - timedelta(days=1)
        self.sel_year, self.sel_month = d.year, d.month
        self._choose_day(d.day)

    def _pick_today(self):
        d = date.today()
        self.sel_year, self.sel_month = d.year, d.month
        self._choose_day(d.day)


# =============================================================================
# APLIKASI UTAMA
# =============================================================================
class StoreUploaderApp(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title(f"Upload Data Harian Versi : {APP_VERSION}")
        self.geometry("1240x800")
        self.minsize(1080, 690)
        self._set_window_icon()

        self.control_cfg = load_control_config()
        self.ftp_rows_cache = {}
        self.store_dropdown_map = {}
        self.is_running = False
        self.stop_requested = False

        self.last_known_today = date.today()
        self._last_ui_refresh_ts = 0.0
        self._target_max_packet = 4 * 1024 * 1024
        self._monitor_refresh_lock = threading.Lock()
        self._monitor_refresh_running = False
        self._monitor_refresh_pending = None
        self._date_filter_after_id = None
        self._date_filter_changed_entry = None
        self._source_snapshots = {}          # {src_id: {filename: (size, mtime)}}
        self._pending_changed_files = set()  # File spesifik yang baru terdeteksi berubah/masuk
        self._retrigger_after_current = False
        self._local_watch_stop_evt = threading.Event()
        self._local_watch_threads = []
        self._ui_log_buffer = []
        self._ui_monitor_buffer = []
        self.after(120, self._flush_ui_buffers)

        self._setup_styles()
        self._build_ui()
        self.after(150, lambda: self.initial_load_async(run_ddl=True))
        self.after(1000, self._auto_watch_tick)
        self.after(2000, lambda: check_for_updates(self, APP_VERSION, silent_if_latest=True))

    def _set_window_icon(self):
        try:
            ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID("ic.uploaddataharian.app")
        except Exception:
            pass

        ico_path = resource_path("app.ico")
        if os.path.exists(ico_path):
            try:
                self.iconbitmap(default=ico_path)
            except Exception:
                self.iconbitmap(ico_path)

        base_dir = os.path.dirname(os.path.abspath(__file__))
        ico_path = os.path.join(base_dir, "ic_upload.ico")
        png_path = os.path.join(base_dir, "ic_upload.png")
        fallback_ico = os.path.join(base_dir, "upload_hr3.ico")

        if os.path.isfile(png_path) and not os.path.isfile(ico_path):
            try:
                from PIL import Image, ImageDraw
                img = Image.open(png_path).convert("RGBA")
                w, h = img.size
                margin = int(min(w, h) * 0.04)
                img = img.crop((margin, margin, w - margin, h - margin)).resize((256, 256), Image.LANCZOS)
                mask = Image.new("L", (256, 256), 0)
                draw = ImageDraw.Draw(mask)
                draw.rounded_rectangle((0, 0, 255, 255), radius=54, fill=255)
                img.putalpha(mask)
                img.save(
                    ico_path,
                    format="ICO",
                    sizes=[(16, 16), (24, 24), (32, 32), (48, 48), (64, 64), (128, 128), (256, 256)]
                )
            except Exception:
                pass

        if os.path.isfile(ico_path):
            try:
                self.iconbitmap(default=ico_path)
                return
            except Exception:
                pass

        if os.path.isfile(png_path):
            try:
                self._app_icon_img = tk.PhotoImage(file=png_path)
                self.iconphoto(True, self._app_icon_img)
                return
            except Exception:
                pass

        if os.path.isfile(fallback_ico):
            try:
                self.iconbitmap(default=fallback_ico)
            except Exception:
                pass

    def _setup_styles(self):
        style = ttk.Style(self)
        if "clam" in style.theme_names():
            style.theme_use("clam")

        self.configure(bg=FLUENT["canvas"])
        style.configure("TFrame", background=FLUENT["canvas"])
        style.configure("Card.TFrame", background=FLUENT["card"])
        style.configure("TLabel", background=FLUENT["canvas"], foreground=FLUENT["fg"], font=("Segoe UI", 9))
        style.configure("Card.TLabel", background=FLUENT["card"], foreground=FLUENT["fg"], font=("Segoe UI", 9))
        style.configure("Muted.TLabel", background=FLUENT["card"], foreground=FLUENT["fg_muted"], font=("Segoe UI", 8))

        style.configure("TCheckbutton", background=FLUENT["card"], foreground=FLUENT["fg"], font=("Segoe UI", 9))
        style.map("TCheckbutton", background=[("active", FLUENT["card"])])

        style.configure("TEntry", fieldbackground=FLUENT["card"], foreground=FLUENT["fg"], bordercolor=FLUENT["stroke_strong"], padding=4)
        style.configure("TCombobox", fieldbackground=FLUENT["card"], background=FLUENT["subtle"], foreground=FLUENT["fg"], bordercolor=FLUENT["stroke_strong"], padding=4)
        style.map("TCombobox", fieldbackground=[("readonly", FLUENT["card"])], selectbackground=[("readonly", FLUENT["brand_tint"])], selectforeground=[("readonly", FLUENT["fg"])])

        style.configure("TLabelframe", background=FLUENT["card"], bordercolor=FLUENT["stroke"], relief="solid", borderwidth=1)
        style.configure("TLabelframe.Label", background=FLUENT["card"], foreground=FLUENT["fg"], font=("Segoe UI", 9, "bold"))

        # Fluent 2 Tabs
        style.configure("TNotebook", background=FLUENT["canvas"], borderwidth=0, tabmargins=(0, 0, 0, 0))
        style.configure(
            "TNotebook.Tab",
            background="#E4E9F0",
            foreground="#424B57",
            bordercolor=FLUENT["stroke"],
            padding=(16, 4),
            font=("Segoe UI", 9, "bold")
        )
        style.map(
            "TNotebook.Tab",
            background=[("selected", FLUENT["brand"]), ("active", "#DCEBFA")],
            foreground=[("selected", "#FFFFFF"), ("active", FLUENT["brand_fg"])],
            expand=[("selected", [0, 0, 0, 0])]
        )

        style.configure(
            "Treeview",
            background=FLUENT["card"],
            fieldbackground=FLUENT["card"],
            foreground=FLUENT["fg"],
            font=("Segoe UI", 9),
            rowheight=25,
            borderwidth=0
        )
        style.configure(
            "Treeview.Heading",
            background=FLUENT["card_alt"],
            foreground=FLUENT["fg"],
            bordercolor=FLUENT["stroke"],
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padding=(8, 6)
        )
        style.map("Treeview.Heading", background=[("active", FLUENT["subtle"])])
        style.map(
            "Treeview",
            background=[("selected", FLUENT["brand_tint"])],
            foreground=[("selected", FLUENT["brand_fg"])]
        )

    def _build_ui(self):
        header = tk.Frame(self, bg=FLUENT["card"], padx=18, pady=11, highlightbackground=FLUENT["stroke"], highlightthickness=1)
        header.pack(fill="x")

        title_box = tk.Frame(header, bg=FLUENT["card"])
        title_box.pack(side="left")

        tk.Label(
            title_box,
            text="Upload Data Harian",
            bg=FLUENT["card"], fg=FLUENT["fg"],
            font=("Segoe UI", 13, "bold")
        ).pack(side="left")

        db_badges = tk.Frame(header, bg=FLUENT["card"])
        db_badges.pack(side="right")

        self.lbl_conn_badge = tk.Label(
            db_badges, text="DB Kontrol: Menghubungkan...",
            bg=FLUENT["subtle"], fg=FLUENT["fg_muted"],
            font=("Segoe UI", 8, "bold"), padx=10, pady=4, cursor="hand2",
            highlightbackground=FLUENT["stroke"], highlightthickness=1
        )
        self.lbl_conn_badge.bind("<Button-1>", lambda _e: self.notebook.select(self.tab_config))
        self.lbl_conn_badge.pack(side="left", padx=(0, 8))

        self.lbl_target_db_badge = tk.Label(
            db_badges, text="DB Data Harian: Menghubungkan...",
            bg=FLUENT["brand_tint"], fg=FLUENT["brand_fg"],
            font=("Segoe UI", 8, "bold"), padx=10, pady=4, cursor="hand2",
            highlightbackground="#C2DDF8", highlightthickness=1
        )
        self.lbl_target_db_badge.bind("<Button-1>", lambda _e: self.notebook.select(self.tab_config))
        self.lbl_target_db_badge.pack(side="left")

        self.btn_cek_update = FluentButton(
            db_badges,
            text="Cek Update",
            variant="subtle",
            pady=2,
            padx=10,
            command=lambda: check_for_updates(self, APP_VERSION, silent_if_latest=False),
        )
        self.btn_cek_update.pack(side="left", padx=(8, 0))

        self.notebook = ttk.Notebook(self)
        self.notebook.pack(fill="both", expand=True, padx=14, pady=(10, 12))

        self.tab_monitor = ttk.Frame(self.notebook, padding=6)
        self.tab_files = ttk.Frame(self.notebook, padding=6)
        self.tab_config = ttk.Frame(self.notebook, padding=6)
        self.tab_logs = ttk.Frame(self.notebook, padding=6)

        self.notebook.add(self.tab_monitor, text="  Monitor & Proses Upload  ")
        self.notebook.add(self.tab_files, text="  Master Nama File  ")
        self.notebook.add(self.tab_config, text="  Konfigurasi Sumber (FTP / Lokal) & SQL  ")
        self.notebook.add(self.tab_logs, text="  Riwayat Log Upload  ")

        self._build_monitor_tab()
        self._build_files_tab()
        self._build_config_tab()
        self._build_logs_tab()

    def _apply_quick_date_preset(self, preset="H1"):
        d1 = d2 = date.today() - timedelta(days=1)
        self.ent_tgl_dari.delete(0, "end")
        self.ent_tgl_dari.insert(0, d1.strftime("%Y-%m-%d"))
        self.ent_tgl_sampai.delete(0, "end")
        self.ent_tgl_sampai.insert(0, d2.strftime("%Y-%m-%d"))
        self._on_date_changed()

    # =========================================================================
    # TAB 1: MONITOR & PROSES UPLOAD
    # =========================================================================
    def _build_monitor_tab(self):
        ctrl_card = ttk.LabelFrame(self.tab_monitor, text=" Parameter Filter, Mode & Auto-Sync Realtime ", padding=10)
        ctrl_card.pack(fill="x", pady=(0, 8))

        h_minus_1 = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")

        row1 = tk.Frame(ctrl_card, bg=FLUENT["card"])
        row1.pack(fill="x", pady=(0, 8))

        ttk.Label(row1, text="Dari Tgl:", style="Card.TLabel").pack(side="left")
        self.ent_tgl_dari = ttk.Entry(row1, width=11, font=("Segoe UI", 9))
        self.ent_tgl_dari.insert(0, h_minus_1)
        self.ent_tgl_dari.pack(side="left", padx=(4, 2))
        self.ent_tgl_dari.bind("<KeyRelease>", self._schedule_date_filter_refresh, add="+")
        self.ent_tgl_dari.bind("<<Paste>>", self._schedule_date_filter_refresh, add="+")
        self.ent_tgl_dari.bind("<Return>", self._commit_date_filter_refresh)
        FluentButton(row1, text="📅", width=3, variant="secondary", pady=2, padx=4,
                     command=lambda: DatePickerPopup(
                         self, self.ent_tgl_dari,
                         lambda _new_date: self._on_date_changed(self.ent_tgl_dari)
                     )).pack(side="left", padx=(0, 8))

        ttk.Label(row1, text="Sampai Tgl:", style="Card.TLabel").pack(side="left")
        self.ent_tgl_sampai = ttk.Entry(row1, width=11, font=("Segoe UI", 9))
        self.ent_tgl_sampai.insert(0, h_minus_1)
        self.ent_tgl_sampai.pack(side="left", padx=(4, 2))
        self.ent_tgl_sampai.bind("<KeyRelease>", self._schedule_date_filter_refresh, add="+")
        self.ent_tgl_sampai.bind("<<Paste>>", self._schedule_date_filter_refresh, add="+")
        self.ent_tgl_sampai.bind("<Return>", self._commit_date_filter_refresh)
        FluentButton(row1, text="📅", width=3, variant="secondary", pady=2, padx=4,
                     command=lambda: DatePickerPopup(
                         self, self.ent_tgl_sampai,
                         lambda _new_date: self._on_date_changed(self.ent_tgl_sampai)
                     )).pack(side="left", padx=(0, 6))

        FluentButton(row1, text="H-1", variant="subtle", pady=2, padx=8,
                     command=lambda: self._apply_quick_date_preset("H1")).pack(side="left", padx=(0, 10))

        ttk.Label(row1, text="Filter Toko:", style="Card.TLabel").pack(side="left")
        self.all_store_dropdown_items = ["Semua Toko"]
        self.store_code_to_label = {}
        self._highlighted_store_item = None

        self.cmb_filter_toko = ttk.Combobox(
            row1,
            width=28,
            state="normal",
            values=self.all_store_dropdown_items,
            postcommand=self._on_store_dropdown_post
        )
        self.cmb_filter_toko.current(0)
        self.cmb_filter_toko.bind("<KeyRelease>", self._on_store_dropdown_keyrelease)
        self.cmb_filter_toko.bind("<Return>", self._on_store_dropdown_enter)
        self.cmb_filter_toko.bind("<KP_Enter>", self._on_store_dropdown_enter)
        self.cmb_filter_toko.bind("<FocusOut>", self._on_store_dropdown_commit)
        self.cmb_filter_toko.bind("<<ComboboxSelected>>", self._on_store_dropdown_selected)
        self.cmb_filter_toko.pack(side="left", padx=(4, 2))
        self.after(150, self._bind_store_popdown_listbox)

        ttk.Label(row1, text="Mode:", style="Card.TLabel").pack(side="left")
        self.cmb_mode = ttk.Combobox(
            row1,
            width=42,
            state="readonly",
            values=[
                "Normal (Lewati file yang sudah sukses)",
                "Smart Update (Upload ulang jika file berubah)",
                "Force Re-upload (Timpa ulang semua file filter)"
            ]
        )
        self.cmb_mode.current(1)
        self.cmb_mode.pack(side="left", padx=(4, 0), fill="x", expand=True)

        row2 = tk.Frame(ctrl_card, bg=FLUENT["card"])
        row2.pack(fill="x")

        left_opts = tk.Frame(row2, bg=FLUENT["card"])
        left_opts.pack(side="left")

        self.var_auto_watch = tk.BooleanVar(value=False)
        chk_auto = tk.Checkbutton(
            left_opts, text="Auto-Sync Realtime (Lokal Event + Smart FTP)",
            variable=self.var_auto_watch, command=self._toggle_auto_watch,
            bg=FLUENT["card"], fg=FLUENT["fg"], activebackground=FLUENT["card"],
            selectcolor=FLUENT["card"], font=("Segoe UI", 9, "bold"), cursor="hand2"
        )
        chk_auto.pack(side="left")

        self.var_auto_rollover_h1 = tk.BooleanVar(value=True)
        chk_rollover = tk.Checkbutton(
            left_opts, text="Auto H-1 Ganti Hari",
            variable=self.var_auto_rollover_h1,
            bg=FLUENT["card"], fg=FLUENT["fg"], activebackground=FLUENT["card"],
            selectcolor=FLUENT["card"], font=("Segoe UI", 9), cursor="hand2"
        )
        chk_rollover.pack(side="left", padx=(10, 6))

        self.lbl_auto_countdown = tk.Label(
            left_opts, text="Realtime: Nonaktif",
            bg=FLUENT["subtle"], fg=FLUENT["fg_muted"],
            font=("Segoe UI", 8, "bold"), padx=8, pady=2,
            highlightbackground=FLUENT["stroke"], highlightthickness=1
        )
        self.lbl_auto_countdown.pack(side="left", padx=(2, 8))

        self.var_recreate_on_force = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            left_opts,
            text="Recreate saat Force",
            variable=self.var_recreate_on_force
        ).pack(side="left")

        btn_frame = tk.Frame(row2, bg=FLUENT["card"])
        btn_frame.pack(side="right")

        self.btn_test = FluentButton(btn_frame, text="Test Koneksi", variant="secondary", command=self.test_connections_async)
        self.btn_test.pack(side="left", padx=4)

        self.btn_start = FluentButton(btn_frame, text="Mulai Upload", variant="primary", command=self.start_upload)
        self.btn_start.pack(side="left", padx=4)

        self.btn_stop = FluentButton(btn_frame, text="Stop", variant="danger", state="disabled", command=self.stop_upload)
        self.btn_stop.pack(side="left", padx=(4, 0))

        # Progress Bar
        prog_frame = ttk.Frame(self.tab_monitor)
        prog_frame.pack(fill="x", pady=(0, 10))

        self.lbl_status = ttk.Label(prog_frame, text="Siap memproses.", font=("Segoe UI", 9, "bold"))
        self.lbl_status.pack(anchor="w")

        self.progress = FluentStripedProgressbar(prog_frame, height=14)
        self.progress.pack(fill="x", pady=(4, 0))

        # Area Utama 2 Kolom
        paned_cols = ttk.PanedWindow(self.tab_monitor, orient="horizontal")
        paned_cols.pack(fill="both", expand=True)

        # ================= KOLOM KIRI =================
        left_col = ttk.Frame(paned_cols)
        paned_cols.add(left_col, weight=5)

        grp_dashboard = ttk.LabelFrame(left_col, text=" Dashboard ", padding=8)
        grp_dashboard.pack(fill="x", pady=(0, 8))

        stats_grid = tk.Frame(grp_dashboard, bg=FLUENT["card"])
        stats_grid.pack(fill="x")
        stats_grid.columnconfigure(0, weight=1, uniform="kpi")
        stats_grid.columnconfigure(1, weight=1, uniform="kpi")

        self.stat_vars = {
            "zip_total": tk.StringVar(value="0"),
            "file_ok": tk.StringVar(value="0"),
            "file_skip": tk.StringVar(value="0"),
            "file_err": tk.StringVar(value="0"),
        }

        cards_meta = [
            ("DATA HARIAN DITEMUKAN", "Total data harian cabang terdeteksi", "zip_total", FLUENT["brand"]),
            ("FILE SUKSES UPLOAD", "File baru & update tersimpan", "file_ok", FLUENT["success"]),
            ("FILE DILEWATI (SKIP)", "File identik (CRC & ukuran sama)", "file_skip", FLUENT["warning"]),
            ("FILE GAGAL", "Perlu cek di Riwayat Log", "file_err", FLUENT["danger"]),
        ]

        for idx, (title, sub, key, accent) in enumerate(cards_meta):
            r_idx = idx // 2
            c_idx = idx % 2
            card = FluentStatCard(stats_grid, title, sub, self.stat_vars[key], accent)
            card.grid(
                row=r_idx,
                column=c_idx,
                sticky="nsew",
                padx=(0 if c_idx == 0 else 4, 4 if c_idx == 0 else 0),
                pady=(0 if r_idx == 0 else 4, 4 if r_idx == 0 else 0)
            )

        grp_per_table = ttk.LabelFrame(left_col, text=" Monitor Per Table SQL (Sesuai Tanggal & Master File) ", padding=8)
        grp_per_table.pack(fill="both", expand=True)

        pt_top = tk.Frame(grp_per_table, bg=FLUENT["card"])
        pt_top.pack(fill="x", pady=(0, 6))
        self.lbl_table_summary_info = ttk.Label(pt_top, text="Ringkasan per tabel tujuan:", style="Card.TLabel", font=("Segoe UI", 8, "bold"))
        self.lbl_table_summary_info.pack(side="left")
        FluentButton(pt_top, text="Refresh Info Table", variant="secondary", pady=2, padx=8, command=self.refresh_per_table_monitor_async).pack(side="right")
        FluentButton(pt_top, text="Optimasi Index", variant="subtle", pady=2, padx=8, command=self.optimize_active_tables_async).pack(side="right", padx=(0, 6))

        pt_wrap = tk.Frame(grp_per_table, bg=FLUENT["card"])
        pt_wrap.pack(fill="both", expand=True)

        pt_cols = ("nama_table", "tgl_info", "jml_toko", "total_baris", "ukuran_db")
        self.tree_per_table = ttk.Treeview(pt_wrap, columns=pt_cols, show="headings", height=8)
        self.tree_per_table.tag_configure("odd", background=FLUENT["card"])
        self.tree_per_table.tag_configure("even", background=FLUENT["card_alt"])
        self.tree_per_table.tag_configure("filled", background=FLUENT["success_tint"], foreground=FLUENT["success_fg"])

        for cid, cname, w in [
            ("nama_table", "Nama Table SQL", 125),
            ("tgl_info", "Tanggal", 85),
            ("jml_toko", "Toko", 68),
            ("total_baris", "Total Baris", 82),
            ("ukuran_db", "Ukuran Tabel", 85),
        ]:
            self.tree_per_table.heading(cid, text=cname)
            self.tree_per_table.column(
                cid, width=w,
                anchor="center" if cid in ("tgl_info", "jml_toko") else ("e" if cid in ("total_baris", "ukuran_db") else "w")
            )

        sb_pt = ttk.Scrollbar(pt_wrap, orient="vertical", command=self.tree_per_table.yview)
        self.tree_per_table.configure(yscrollcommand=sb_pt.set)
        self.tree_per_table.pack(side="left", fill="both", expand=True)
        sb_pt.pack(side="right", fill="y")

        # ================= KOLOM KANAN =================
        right_col = ttk.PanedWindow(paned_cols, orient="vertical")
        paned_cols.add(right_col, weight=6)

        grp_activity = ttk.LabelFrame(right_col, text=" Log Aktivitas Upload File ", padding=8)
        right_col.add(grp_activity, weight=3)

        act_wrap = tk.Frame(grp_activity, bg=FLUENT["card"])
        act_wrap.pack(fill="both", expand=True)

        cols = ("waktu", "toko", "inner_file", "target_table", "rows", "status")
        self.tree_monitor = ttk.Treeview(act_wrap, columns=cols, show="headings", height=8)
        self.tree_monitor.tag_configure("SUCCESS", background=FLUENT["success_tint"], foreground=FLUENT["success_fg"])
        self.tree_monitor.tag_configure("UPDATED", background=FLUENT["brand_tint"], foreground=FLUENT["brand_fg"])
        self.tree_monitor.tag_configure("ERROR", background=FLUENT["danger_tint"], foreground=FLUENT["danger_fg"])

        headers_cfg = [
            ("waktu", "Waktu", 68),
            ("toko", "Toko", 58),
            ("inner_file", "File Ekstrak", 140),
            ("target_table", "Tabel SQL", 120),
            ("rows", "Baris", 62),
            ("status", "Status", 140),
        ]
        for col_id, text_h, width in headers_cfg:
            self.tree_monitor.heading(col_id, text=text_h)
            self.tree_monitor.column(
                col_id, width=width,
                anchor="center" if col_id in ("waktu", "toko", "rows") else "w"
            )

        sb_mon = ttk.Scrollbar(act_wrap, orient="vertical", command=self.tree_monitor.yview)
        self.tree_monitor.configure(yscrollcommand=sb_mon.set)
        self.tree_monitor.pack(side="left", fill="both", expand=True)
        sb_mon.pack(side="right", fill="y")

        grp_console = ttk.LabelFrame(right_col, text=" Log Proses (Console) ", padding=6)
        right_col.add(grp_console, weight=2)

        self.txt_console = scrolledtext.ScrolledText(
            grp_console, height=15, font=("Consolas", 9),
            bg=FLUENT["console_bg"], fg=FLUENT["console_fg"], relief="flat", bd=0, state="disabled"
        )
        self.txt_console.pack(fill="both", expand=True)

    # =========================================================================
    # TAB 2: MASTER NAMA FILE
    # =========================================================================
    def _build_files_tab(self):
        info = tk.Label(
            self.tab_files,
            text="Variabel yang didukung pada Prefix Nama File & Nama Table: thnblntgl (yymmdd), tglblnthn (ddmmyy), thnbln (yymm), blnthn (mmyy), blntgl (mmdd), tglbln (ddmm).",
            bg=FLUENT["brand_tint"], fg=FLUENT["brand_fg"],
            font=("Segoe UI", 8, "bold"), padx=12, pady=7, anchor="w",
            highlightbackground="#C2DDF8", highlightthickness=1
        )
        info.pack(fill="x", pady=(0, 8))

        form = ttk.LabelFrame(self.tab_files, text=" Tambah / Edit Aturan File & Retensi Hapus Otomatis ", padding=10)
        form.pack(fill="x", pady=(0, 8))

        self.var_mf_id = tk.StringVar(value="")
        ttk.Label(form, text="Prefix File:", style="Card.TLabel").grid(row=0, column=0, sticky="w", padx=4)
        self.ent_mf_file = ttk.Entry(form, width=20)
        self.ent_mf_file.grid(row=0, column=1, padx=4)

        ttk.Label(form, text="Nama Table SQL:", style="Card.TLabel").grid(row=0, column=2, sticky="w", padx=(8, 4))
        self.ent_mf_table = ttk.Entry(form, width=20)
        self.ent_mf_table.grid(row=0, column=3, padx=4)

        ttk.Label(form, text="Upload:", style="Card.TLabel").grid(row=0, column=4, sticky="w", padx=(8, 4))
        self.cmb_mf_uplod = ttk.Combobox(form, width=4, state="readonly", values=["y", "n"])
        self.cmb_mf_uplod.current(0)
        self.cmb_mf_uplod.grid(row=0, column=5, padx=4)

        ttk.Label(form, text="Auto Hapus:", style="Card.TLabel").grid(row=0, column=6, sticky="w", padx=(8, 4))
        self.cmb_mf_autodel = ttk.Combobox(form, width=4, state="readonly", values=["n", "y"])
        self.cmb_mf_autodel.current(0)
        self.cmb_mf_autodel.grid(row=0, column=7, padx=4)

        ttk.Label(form, text="Retensi (Bln):", style="Card.TLabel").grid(row=0, column=8, sticky="w", padx=(8, 4))
        self.ent_mf_retensi = ttk.Entry(form, width=5)
        self.ent_mf_retensi.insert(0, "12")
        self.ent_mf_retensi.grid(row=0, column=9, padx=4)

        form.columnconfigure(1, weight=1)
        form.columnconfigure(3, weight=1)
        actions = ttk.Frame(form)
        actions.grid(row=1, column=0, columnspan=10, sticky="w", pady=(8, 0))
        FluentButton(actions, text="Simpan", variant="primary", command=self.save_master_file).pack(side="left", padx=(0, 4))
        FluentButton(actions, text="Baru", variant="secondary", command=self.clear_master_file_form).pack(side="left", padx=4)
        FluentButton(actions, text="Hapus", variant="danger_subtle", command=self.delete_master_file).pack(side="left", padx=4)
        FluentButton(actions, text="Reset Kunci Kolom", variant="secondary", command=self.reset_selected_schema_lock).pack(side="left", padx=4)
        FluentButton(actions, text="Jalankan Hapus Otomatis", variant="subtle", command=lambda: self.run_retention_cleanup_async(silent=False)).pack(side="left", padx=4)
        FluentButton(actions, text="Import Pengaturan", variant="secondary", command=self.import_master_file_settings).pack(side="left", padx=(12, 4))
        FluentButton(actions, text="Export Pengaturan", variant="secondary", command=self.export_master_file_settings).pack(side="left", padx=4)

        tbl_wrap = ttk.Frame(self.tab_files)
        tbl_wrap.pack(fill="both", expand=True)

        self.tree_files = ttk.Treeview(
            tbl_wrap,
            columns=("id", "nama_file", "nama_table", "uplod", "auto_hapus", "retensi_bulan", "schema_lock"),
            show="headings"
        )
        self.tree_files.tag_configure("odd", background=FLUENT["card"])
        self.tree_files.tag_configure("even", background=FLUENT["card_alt"])
        self.tree_files.heading("id", text="ID")
        self.tree_files.heading("nama_file", text="Prefix Nama File")
        self.tree_files.heading("nama_table", text="Nama Table SQL")
        self.tree_files.heading("uplod", text="Upload")
        self.tree_files.heading("auto_hapus", text="Auto Hapus")
        self.tree_files.heading("retensi_bulan", text="Retensi (Bulan)")
        self.tree_files.heading("schema_lock", text="Kunci Kolom")
        self.tree_files.column("id", width=50, anchor="center")
        self.tree_files.column("nama_file", width=200)
        self.tree_files.column("nama_table", width=200)
        self.tree_files.column("uplod", width=65, anchor="center")
        self.tree_files.column("auto_hapus", width=85, anchor="center")
        self.tree_files.column("retensi_bulan", width=105, anchor="center")
        self.tree_files.column("schema_lock", width=130, anchor="center")
        self.tree_files.bind("<<TreeviewSelect>>", self.on_select_master_file)

        sb = ttk.Scrollbar(tbl_wrap, orient="vertical", command=self.tree_files.yview)
        self.tree_files.configure(yscrollcommand=sb.set)
        self.tree_files.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")

    # =========================================================================
    # TAB 3: KONFIGURASI SUMBER (FTP / LOKAL) & SQL
    # =========================================================================
    def _build_config_tab(self):
        grp_ctrl = ttk.LabelFrame(self.tab_config, text=" 1. Koneksi Database Kontrol (Penyimpan master_ftp, master_nama_file, master_sql, log_upload) ", padding=8)
        grp_ctrl.pack(fill="x", pady=(0, 8))

        self.ent_ctrl_host = self._add_labeled_entry(grp_ctrl, "Host:", 0, 0, self.control_cfg.get("host", "127.0.0.1"), 16)
        self.ent_ctrl_port = self._add_labeled_entry(grp_ctrl, "Port:", 0, 2, str(self.control_cfg.get("port", 3306)), 7)
        self.ent_ctrl_user = self._add_labeled_entry(grp_ctrl, "User:", 0, 4, self.control_cfg.get("user", "root"), 13)
        self.ent_ctrl_pass = self._add_labeled_entry(grp_ctrl, "Pass:", 0, 6, self.control_cfg.get("pass", ""), 13, show="*")
        self.ent_ctrl_db = self._add_labeled_entry(grp_ctrl, "Database:", 0, 8, self.control_cfg.get("database", "db_retail_etl"), 16)
        FluentButton(grp_ctrl, text="Simpan & Init Tabel", variant="secondary", command=self.save_and_init_control_db).grid(row=0, column=10, padx=(8, 0))

        grp_sql = ttk.LabelFrame(self.tab_config, text=" 2. Konfigurasi DB Data Harian / SQL Tujuan (Tabel master_sql) ", padding=8)
        grp_sql.pack(fill="x", pady=(0, 8))

        self.ent_sql_host = self._add_labeled_entry(grp_sql, "SQL Host:", 0, 0, "", 16)
        self.ent_sql_port = self._add_labeled_entry(grp_sql, "Port:", 0, 2, "3306", 7)
        self.ent_sql_user = self._add_labeled_entry(grp_sql, "User:", 0, 4, "", 13)
        self.ent_sql_pass = self._add_labeled_entry(grp_sql, "Pass:", 0, 6, "", 13, show="*")
        self.ent_sql_db = self._add_labeled_entry(grp_sql, "DB Data Harian:", 0, 8, "", 16)
        FluentButton(grp_sql, text="Simpan Master SQL", variant="primary", command=self.save_master_sql).grid(row=0, column=10, padx=(8, 0))

        grp_ftp = ttk.LabelFrame(self.tab_config, text=" 3. Daftar Sumber Data Harian (FTP Server maupun Direktori Lokal / Copy-Paste) ", padding=8)
        grp_ftp.pack(fill="both", expand=True)

        ftp_form = tk.Frame(grp_ftp, bg=FLUENT["card"])
        ftp_form.pack(fill="x", pady=(0, 6))

        self.var_ftp_id = tk.StringVar(value="")

        ttk.Label(ftp_form, text="Tipe:", style="Card.TLabel").grid(row=0, column=0, sticky="w", padx=(6, 3), pady=3)
        self.cmb_ftp_tipe = ttk.Combobox(ftp_form, width=8, state="readonly", values=["FTP", "LOKAL"])
        self.cmb_ftp_tipe.current(0)
        self.cmb_ftp_tipe.bind("<<ComboboxSelected>>", self._on_source_type_changed)
        self.cmb_ftp_tipe.grid(row=0, column=1, sticky="w", padx=(0, 6), pady=3)

        self.ent_ftp_nama = self._add_labeled_entry(ftp_form, "Nama Sumber:", 0, 2, "FTP Utama", 15)
        self.ent_ftp_host = self._add_labeled_entry(ftp_form, "FTP Host:", 0, 4, "", 15)
        self.ent_ftp_port = self._add_labeled_entry(ftp_form, "Port:", 0, 6, "21", 6)
        self.ent_ftp_user = self._add_labeled_entry(ftp_form, "User:", 0, 8, "", 12)
        self.ent_ftp_pass = self._add_labeled_entry(ftp_form, "Pass:", 0, 10, "", 12, show="*")

        ttk.Label(ftp_form, text="Direktori / Path:", style="Card.TLabel").grid(row=1, column=0, sticky="w", padx=(6, 3), pady=3)
        self.ent_ftp_dir = ttk.Entry(ftp_form, width=36)
        self.ent_ftp_dir.insert(0, "/")
        self.ent_ftp_dir.grid(row=1, column=1, columnspan=3, sticky="w", padx=(0, 4), pady=3)

        FluentButton(ftp_form, text="Browse Folder...", variant="secondary", pady=3, padx=8, command=self._browse_local_folder).grid(row=1, column=4, sticky="w", padx=(0, 8), pady=3)

        ttk.Label(ftp_form, text="Aktif (y/n):", style="Card.TLabel").grid(row=1, column=5, sticky="w", padx=(4, 3))
        self.cmb_ftp_active = ttk.Combobox(ftp_form, width=5, state="readonly", values=["y", "n"])
        self.cmb_ftp_active.current(0)
        self.cmb_ftp_active.grid(row=1, column=6, sticky="w")

        ftp_btns = tk.Frame(ftp_form, bg=FLUENT["card"])
        ftp_btns.grid(row=1, column=7, columnspan=5, sticky="w", padx=(8, 0))
        FluentButton(ftp_btns, text="Simpan Sumber", variant="primary", command=self.save_master_ftp).pack(side="left", padx=3)
        FluentButton(ftp_btns, text="Tambah Baru", variant="secondary", command=self.clear_master_ftp_form).pack(side="left", padx=3)
        FluentButton(ftp_btns, text="Test Sumber Ini", variant="success", command=self.test_single_ftp_form).pack(side="left", padx=3)
        FluentButton(ftp_btns, text="Hapus Terpilih", variant="danger_subtle", command=self.delete_master_ftp).pack(side="left", padx=3)

        ftp_tbl_wrap = tk.Frame(grp_ftp, bg=FLUENT["card"])
        ftp_tbl_wrap.pack(fill="both", expand=True)

        ftp_cols = ("id", "tipe_sumber", "nama_koneksi", "host", "port", "user", "pass_mask", "direktori", "is_active")
        self.tree_ftp = ttk.Treeview(ftp_tbl_wrap, columns=ftp_cols, show="headings", height=6)
        self.tree_ftp.tag_configure("odd", background=FLUENT["card"])
        self.tree_ftp.tag_configure("even", background=FLUENT["card_alt"])
        for cid, cname, w in [
            ("id", "ID", 42),
            ("tipe_sumber", "Tipe", 65),
            ("nama_koneksi", "Nama Sumber", 150),
            ("host", "FTP Host / Info", 140),
            ("port", "Port", 50),
            ("user", "User", 100),
            ("pass_mask", "Password", 80),
            ("direktori", "Direktori / Path Lokal", 240),
            ("is_active", "Aktif", 50),
        ]:
            self.tree_ftp.heading(cid, text=cname)
            self.tree_ftp.column(cid, width=w, anchor="center" if cid in ("id", "tipe_sumber", "port", "is_active") else "w")

        self.tree_ftp.bind("<<TreeviewSelect>>", self.on_select_master_ftp)
        sb_ftp = ttk.Scrollbar(ftp_tbl_wrap, orient="vertical", command=self.tree_ftp.yview)
        self.tree_ftp.configure(yscrollcommand=sb_ftp.set)
        self.tree_ftp.pack(side="left", fill="both", expand=True)
        sb_ftp.pack(side="right", fill="y")

    def _add_labeled_entry(self, parent, label_text, r, c, default_val, width, show=None, colspan=1):
        ttk.Label(parent, text=label_text, style="Card.TLabel").grid(row=r, column=c, sticky="w", padx=(6, 3), pady=3)
        ent = ttk.Entry(parent, width=width, show=show if show else "")
        ent.insert(0, default_val)
        ent.grid(row=r, column=c + 1, columnspan=colspan, sticky="w", padx=(0, 6), pady=3)
        return ent

    # =========================================================================
    # TAB 4: RIWAYAT LOG UPLOAD
    # =========================================================================
    def _build_logs_tab(self):
        top = ttk.Frame(self.tab_logs)
        top.pack(fill="x", pady=(0, 8))

        ttk.Label(top, text="Cari (Toko / File / Tabel / Status / Error):").pack(side="left")
        self.ent_log_search = ttk.Entry(top, width=28)
        self.ent_log_search.pack(side="left", padx=(6, 8))
        self.ent_log_search.bind("<Return>", lambda _e: self.load_upload_logs_async())

        ttk.Label(top, text="Filter Status:").pack(side="left")
        self.cmb_log_status = ttk.Combobox(top, width=14, state="readonly", values=["Semua Status", "SUCCESS", "ERROR"])
        self.cmb_log_status.current(0)
        self.cmb_log_status.bind("<<ComboboxSelected>>", lambda _e: self.load_upload_logs_async())
        self.cmb_log_status.pack(side="left", padx=(4, 8))

        FluentButton(top, text="Refresh / Cari", variant="primary", command=self.load_upload_logs_async).pack(side="left", padx=4)
        FluentButton(
            top,
            text="Reset Log Terpilih (Agar Bisa Upload Ulang)",
            variant="danger_subtle",
            command=self.delete_selected_logs
        ).pack(side="right")

        cols = ("id", "uploaded_at", "sumber_ftp", "nama_file_zip", "kode_toko", "tgl_data", "nama_file_dalam", "nama_table", "jumlah_baris", "file_size", "status", "keterangan")
        self.tree_logs = ttk.Treeview(self.tab_logs, columns=cols, show="headings")
        self.tree_logs.tag_configure("SUCCESS", background=FLUENT["card"], foreground=FLUENT["fg"])
        self.tree_logs.tag_configure("FAILED", background=FLUENT["danger_tint"], foreground=FLUENT["danger_fg"])

        for cid, cname, w in [
            ("id", "ID", 48),
            ("uploaded_at", "Waktu Upload", 125),
            ("sumber_ftp", "Sumber", 110),
            ("nama_file_zip", "Arsip", 102),
            ("kode_toko", "Toko", 52),
            ("tgl_data", "Tgl Data", 80),
            ("nama_file_dalam", "File Ekstrak", 145),
            ("nama_table", "Tabel SQL", 115),
            ("jumlah_baris", "Baris", 58),
            ("file_size", "Ukuran", 70),
            ("status", "Status", 68),
            ("keterangan", "Keterangan / Pesan Error", 220),
        ]:
            self.tree_logs.heading(cid, text=cname)
            self.tree_logs.column(
                cid, width=w,
                anchor="center" if cid in ("id", "kode_toko", "tgl_data", "jumlah_baris", "status") else ("e" if cid == "file_size" else "w")
            )

        sb = ttk.Scrollbar(self.tab_logs, orient="vertical", command=self.tree_logs.yview)
        self.tree_logs.configure(yscrollcommand=sb.set)
        self.tree_logs.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")

    # =========================================================================
    # DATABASE HELPER, KEEPALIVE, SAFE ROLLBACK & MIGRASI SCHEMA KONTROL
    # =========================================================================
    def _enable_tcp_keepalive(self, conn):
        """Mengaktifkan TCP Keepalive agar firewall/router tidak memutus query panjang."""
        try:
            sock = getattr(conn, "_sock", None)
            if sock is not None:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                if os.name == "nt" and hasattr(socket, "SIO_KEEPALIVE_VALS"):
                    sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 15000, 5000))
        except Exception:
            pass
    def get_control_conn(self):
        conn = _pymysql_connect_compat(
            host=self.control_cfg["host"],
            port=int(self.control_cfg["port"]),
            user=self.control_cfg["user"],
            password=self.control_cfg["pass"],
            database=self.control_cfg["database"],
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=30,
            read_timeout=600,
            write_timeout=600,
            cursorclass=pymysql.cursors.DictCursor
        )
        self._enable_tcp_keepalive(conn)
        return conn

    def _open_target_conn(self, sql_cfg, target_db=None):
        kwargs = dict(
            host=sql_cfg["host"],
            port=int(sql_cfg.get("port") or 3306),
            user=sql_cfg["user"],
            password=sql_cfg["pass"],
            charset="utf8mb4",
            autocommit=False,
            connect_timeout=20,
            read_timeout=180,
            write_timeout=180,
            cursorclass=pymysql.cursors.DictCursor
        )
        if target_db:
            kwargs["database"] = target_db
        conn = _pymysql_connect_compat(**kwargs)
        self._enable_tcp_keepalive(conn)
        self._optimize_target_session(conn)
        return conn

    def _optimize_target_session(self, conn):
        if not conn:
            return
        try:
            with conn.cursor() as cur:
                cur.execute("SET SESSION unique_checks=0, SESSION foreign_key_checks=0")
                cur.execute("SELECT @@max_allowed_packet AS pkt")
                row = cur.fetchone()
                if row and row.get("pkt"):
                    self._target_max_packet = max(1024 * 1024, int(row["pkt"]))
        except Exception:
            pass

    def _restore_target_session(self, conn):
        if not conn:
            return
        try:
            with conn.cursor() as cur:
                cur.execute("SET SESSION unique_checks=1, SESSION foreign_key_checks=1")
        except Exception:
            pass

    def _ensure_control_indexes(self, ctrl_conn):
        try:
            with ctrl_conn.cursor() as cur:
                cur.execute("SHOW INDEX FROM `log_upload`")
                idx_names = {r.get("Key_name") for r in cur.fetchall()}
                if "idx_log_tgl_zip" not in idx_names:
                    cur.execute(
                        "ALTER TABLE `log_upload` ADD INDEX `idx_log_tgl_zip` (`tgl_data`, `nama_file_zip`, `nama_file_dalam`)"
                    )
            ctrl_conn.commit()
        except Exception:
            pass

    def _safe_rollback(self, conn):
        if not conn:
            return
        try:
            if getattr(conn, "open", False) and getattr(conn, "_sock", None) is not None:
                conn.rollback()
        except Exception:
            pass

    def _safe_close(self, conn):
        if not conn:
            return
        try:
            if hasattr(conn, "quit"):
                conn.quit()
            else:
                conn.close()
        except Exception:
            pass

    def _ensure_conn_alive(self, conn, reconnect_fn):
        """Memeriksa socket tanpa ping(reconnect=True); buat koneksi baru jika terputus."""
        try:
            if conn and getattr(conn, "open", False) and getattr(conn, "_sock", None) is not None:
                conn.ping(reconnect=False)
                return conn
        except Exception:
            pass
        self._safe_close(conn)
        return reconnect_fn()

    def ensure_control_tables(self):
        conn = _pymysql_connect_compat(
            host=self.control_cfg["host"],
            port=int(self.control_cfg["port"]),
            user=self.control_cfg["user"],
            password=self.control_cfg["pass"],
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=30,
            read_timeout=600,
            write_timeout=600
        )
        self._enable_tcp_keepalive(conn)
        db_name = sanitize_identifier(self.control_cfg["database"], "db_retail_etl")
        with conn.cursor() as cur:
            db_cs_clause, _ = _get_ddl_charset_clauses(conn)
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{db_name}` {db_cs_clause}")
            cur.execute(f"USE `{db_name}`")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS master_ftp (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    tipe_sumber VARCHAR(20) NOT NULL DEFAULT 'FTP',
                    nama_koneksi VARCHAR(100) DEFAULT 'FTP Utama',
                    host VARCHAR(150) NOT NULL,
                    port INT NOT NULL DEFAULT 21,
                    user VARCHAR(100) NOT NULL,
                    pass VARCHAR(150) NOT NULL,
                    direktori VARCHAR(255) NOT NULL DEFAULT '/',
                    is_active CHAR(1) NOT NULL DEFAULT 'y'
                )
            """)
            try:
                cur.execute("SELECT `tipe_sumber` FROM `master_ftp` LIMIT 1")
            except pymysql.err.ProgrammingError as pe:
                if pe.args and pe.args[0] == 1054:
                    cur.execute("ALTER TABLE `master_ftp` ADD COLUMN `tipe_sumber` VARCHAR(20) NOT NULL DEFAULT 'FTP' AFTER `id`")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS master_nama_file (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    nama_file VARCHAR(100) NOT NULL,
                    nama_table VARCHAR(100) NOT NULL,
                    uplod CHAR(1) NOT NULL DEFAULT 'y'
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS master_sql (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    host VARCHAR(150) NOT NULL,
                    port INT NOT NULL DEFAULT 3306,
                    user VARCHAR(100) NOT NULL,
                    pass VARCHAR(150) NOT NULL,
                    database_name VARCHAR(100) NOT NULL,
                    is_active CHAR(1) NOT NULL DEFAULT 'y'
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS log_upload (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    sumber_ftp VARCHAR(100) DEFAULT NULL,
                    nama_file_zip VARCHAR(100) NOT NULL,
                    nama_file_dalam VARCHAR(150) NOT NULL,
                    kode_toko VARCHAR(10) NOT NULL,
                    tgl_data DATE NOT NULL,
                    nama_table VARCHAR(100) NOT NULL,
                    jumlah_baris INT NOT NULL DEFAULT 0,
                    archive_size BIGINT NOT NULL DEFAULT 0,
                    file_size BIGINT NOT NULL DEFAULT 0,
                    inner_crc BIGINT NOT NULL DEFAULT 0,
                    file_mtime VARCHAR(50) DEFAULT NULL,
                    status VARCHAR(20) NOT NULL DEFAULT 'SUCCESS',
                    keterangan TEXT,
                    uploaded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE KEY uq_zip_inner (nama_file_zip, nama_file_dalam)
                )
            """)
            for col_name, col_ddl in [
                ("sumber_ftp", "VARCHAR(100) DEFAULT NULL AFTER id"),
                ("archive_size", "BIGINT NOT NULL DEFAULT 0 AFTER jumlah_baris"),
                ("inner_crc", "BIGINT NOT NULL DEFAULT 0 AFTER file_size"),
            ]:
                try:
                    cur.execute(f"SELECT `{col_name}` FROM `log_upload` LIMIT 1")
                except pymysql.err.ProgrammingError as pe:
                    if pe.args and pe.args[0] == 1054:
                        cur.execute(f"ALTER TABLE `log_upload` ADD COLUMN `{col_name}` {col_ddl}")
        self._safe_close(conn)

    def initial_load_async(self, run_ddl=False):
        threading.Thread(target=self._worker_initial_load, args=(run_ddl,), daemon=True).start()

    def _worker_initial_load(self, run_ddl=False):
        try:
            if run_ddl:
                self.ensure_control_tables()

            try:
                conn = self.get_control_conn()
            except (pymysql.err.OperationalError, pymysql.err.ProgrammingError) as db_err:
                if db_err.args and db_err.args[0] in (1049, 1146):
                    self.ensure_control_tables()
                    conn = self.get_control_conn()
                else:
                    raise

            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                    sql_row = cur.fetchone()
                    cur.execute("SELECT * FROM master_ftp ORDER BY id ASC")
                    ftp_rows = cur.fetchall()
                    file_rows = self._fetch_master_file_rows(cur)
            except pymysql.err.ProgrammingError as tbl_err:
                self._safe_close(conn)
                if tbl_err.args and tbl_err.args[0] == 1146:
                    self.ensure_control_tables()
                    conn = self.get_control_conn()
                    with conn.cursor() as cur:
                        cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                        sql_row = cur.fetchone()
                        cur.execute("SELECT * FROM master_ftp ORDER BY id ASC")
                        ftp_rows = cur.fetchall()
                        file_rows = self._fetch_master_file_rows(cur)
                else:
                    raise
            self._safe_close(conn)

            def _apply_ui():
                self.lbl_conn_badge.configure(
                    text=f"DB Kontrol: {self.control_cfg['host']} ({self.control_cfg['database']})",
                    bg=FLUENT["success_tint"], fg=FLUENT["success_fg"], highlightbackground="#A7E3A5"
                )
                if sql_row:
                    self.ent_sql_host.delete(0, "end"); self.ent_sql_host.insert(0, sql_row["host"])
                    self.ent_sql_port.delete(0, "end"); self.ent_sql_port.insert(0, str(sql_row["port"]))
                    self.ent_sql_user.delete(0, "end"); self.ent_sql_user.insert(0, sql_row["user"])
                    self.ent_sql_pass.delete(0, "end"); self.ent_sql_pass.insert(0, sql_row["pass"])
                    self.ent_sql_db.delete(0, "end"); self.ent_sql_db.insert(0, sql_row["database_name"])
                    self.lbl_target_db_badge.configure(
                        text=f"DB Data Harian: {sql_row['host']} ({sql_row['database_name']})",
                        bg=FLUENT["brand_tint"], fg=FLUENT["brand_fg"], highlightbackground="#C2DDF8"
                    )
                else:
                    self.lbl_target_db_badge.configure(
                        text="DB Data Harian: Belum diatur",
                        bg=FLUENT["danger_tint"], fg=FLUENT["danger_fg"], highlightbackground="#F1BBBC"
                    )

                self._render_master_ftp_rows(ftp_rows)
                self._render_master_file_rows(file_rows)
                self.load_upload_logs_async()
                self.refresh_store_dropdown_async()
                self.refresh_per_table_monitor_async()

            self.after(0, _apply_ui)
        except Exception as e:
            err_detail = str(e)
            self.after(0, lambda: self.lbl_conn_badge.configure(
                text="DB Kontrol: Gagal Terhubung",
                bg=FLUENT["danger_tint"], fg=FLUENT["danger_fg"], highlightbackground="#F1BBBC"
            ))
            self.log_console(f"[WARN] Belum terhubung ke DB Kontrol: {err_detail}")

    def _render_master_ftp_rows(self, rows):
        for item in self.tree_ftp.get_children():
            self.tree_ftp.delete(item)
        self.ftp_rows_cache.clear()
        for idx, r in enumerate(rows):
            self.ftp_rows_cache[str(r["id"])] = r
            tipe = (r.get("tipe_sumber") or "FTP").upper()
            self.tree_ftp.insert("", "end", values=(
                r["id"],
                tipe,
                r.get("nama_koneksi") or f"Sumber-{r['id']}",
                r["host"],
                r["port"],
                r["user"],
                "******" if (r["pass"] and tipe == "FTP") else "-",
                r["direktori"],
                r["is_active"]
            ), tags=("even" if idx % 2 else "odd",))

    def _ensure_master_file_schema_cols(self, cur):
        cur.execute("SHOW COLUMNS FROM `master_nama_file`")
        existing = {r["Field"].lower() for r in cur.fetchall()}
        if "auto_hapus" not in existing:
            cur.execute("ALTER TABLE `master_nama_file` ADD COLUMN `auto_hapus` CHAR(1) NOT NULL DEFAULT 'n' AFTER `uplod`")
        if "retensi_bulan" not in existing:
            cur.execute("ALTER TABLE `master_nama_file` ADD COLUMN `retensi_bulan` INT NOT NULL DEFAULT 12 AFTER `auto_hapus`")
        if "schema_locked" not in existing:
            cur.execute("ALTER TABLE `master_nama_file` ADD COLUMN `schema_locked` CHAR(1) NOT NULL DEFAULT 'n' AFTER `retensi_bulan`")
        if "locked_columns_json" not in existing:
            cur.execute("ALTER TABLE `master_nama_file` ADD COLUMN `locked_columns_json` MEDIUMTEXT NULL AFTER `schema_locked`")
    
    def _fetch_master_file_rows(self, cur):
        self._ensure_master_file_schema_cols(cur)
        cur.execute(
            "SELECT id, nama_file, nama_table, uplod, "
            "COALESCE(auto_hapus, 'n') AS auto_hapus, "
            "COALESCE(retensi_bulan, 12) AS retensi_bulan, "
            "COALESCE(schema_locked, 'n') AS schema_locked, "
            "locked_columns_json "
            "FROM master_nama_file ORDER BY id ASC"
        )
        return cur.fetchall()

    def _render_master_file_rows(self, rows):
        for item in self.tree_files.get_children():
            self.tree_files.delete(item)
        for idx, r in enumerate(rows):
            is_locked = (r.get("schema_locked") or "n").lower() == "y" and bool(r.get("locked_columns_json"))
            lock_label = "Terkunci" if is_locked else "Otomatis (Baru)"
            if is_locked:
                try:
                    cols_cnt = len(json.loads(r["locked_columns_json"]))
                    lock_label = f"Terkunci ({cols_cnt} kol)"
                except Exception:
                    pass
            self.tree_files.insert(
                "", "end",
                values=(
                    r["id"],
                    r["nama_file"],
                    r["nama_table"],
                    r["uplod"],
                    (r.get("auto_hapus") or "n").lower(),
                    int(r.get("retensi_bulan") or 12),
                    lock_label
                ),
                tags=("even" if idx % 2 else "odd",)
            )

    def reset_selected_schema_lock(self):
        sel = self.tree_files.selection()
        if not sel:
            messagebox.showinfo("Info", "Pilih baris aturan file yang ingin di-reset kuncian kolomnya.")
            return
        if not messagebox.askyesno("Konfirmasi", "Reset kuncian kolom untuk aturan terpilih?\nStruktur kolom akan dipelajari & dikunci ulang pada upload berikutnya."):
            return
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                self._ensure_master_file_schema_cols(cur)
                for item in sel:
                    row_id = int(self.tree_files.item(item, "values")[0])
                    cur.execute(
                        "UPDATE master_nama_file SET schema_locked='n', locked_columns_json=NULL WHERE id=%s",
                        (row_id,)
                    )
                conn.commit()
            self._safe_close(conn)
            self.load_master_files()
        except Exception as e:
            messagebox.showerror("Error", f"Gagal mereset kunci kolom: {e}")

    # =========================================================================
    # STORE DROPDOWN (toko_thnbln) & VALID STORE SET PER BULAN
    # =========================================================================
    def _schedule_date_filter_refresh(self, event=None):
        if event is not None and event.widget in (self.ent_tgl_dari, self.ent_tgl_sampai):
            self._date_filter_changed_entry = event.widget
        if self._date_filter_after_id is not None:
            self.after_cancel(self._date_filter_after_id)
        self._date_filter_after_id = self.after(500, self._commit_date_filter_refresh)

    def _commit_date_filter_refresh(self, event=None):
        self._date_filter_after_id = None
        if event is not None and event.widget in (self.ent_tgl_dari, self.ent_tgl_sampai):
            self._date_filter_changed_entry = event.widget
        self._on_date_changed(self._date_filter_changed_entry)

    def _on_date_changed(self, changed_entry=None):
        if self._date_filter_after_id is not None:
            self.after_cancel(self._date_filter_after_id)
            self._date_filter_after_id = None
        try:
            dt_dari = datetime.strptime(self.ent_tgl_dari.get().strip(), "%Y-%m-%d").date()
            dt_sampai = datetime.strptime(self.ent_tgl_sampai.get().strip(), "%Y-%m-%d").date()
        except ValueError:
            return
        if dt_dari > dt_sampai:
            self.log_console("[INFO] Tanggal akhir tidak boleh lebih kecil dari tanggal awal.")
            return
        if changed_entry is self.ent_tgl_dari:
            return
        self.refresh_store_dropdown_async()
        self.refresh_per_table_monitor_async()
        if self.var_auto_watch.get():
            self.log_console(
                "[REALTIME] Filter tanggal berubah; gunakan Mulai Upload untuk "
                "memproses ulang arsip yang sudah ada pada periode tersebut."
            )
   
    def _ensure_tokothnbln_indexes(self, target_conn, tbl_toko, col_toko):
        """Cek index pada tabel tokothnbln; tambahkan index jika belum ada."""
        try:
            with target_conn.cursor() as cur:
                cur.execute(f"SHOW INDEX FROM `{tbl_toko}`")
                leading_cols = {
                    (r.get("Column_name") or "").lower()
                    for r in cur.fetchall()
                    if int(r.get("Seq_in_index") or 0) == 1
                }

                cur.execute(f"SHOW COLUMNS FROM `{tbl_toko}`")
                col_types = {r["Field"].lower(): (r["Field"], r["Type"].upper()) for r in cur.fetchall()}

                candidates = []
                if col_toko:
                    candidates.append(col_toko)
                for cand in ("toko", "kdtk", "kode_toko", "kodetoko", "shop"):
                    if cand in col_types and cand not in {c.lower() for c in candidates}:
                        candidates.append(col_types[cand][0])

                added = []
                for c_name in candidates:
                    cl = c_name.lower()
                    if cl in leading_cols:
                        continue
                    actual_c, ctype = col_types.get(cl, (c_name, "VARCHAR(10)"))
                    idx_name = sanitize_identifier(f"idx_{tbl_toko}_{actual_c}")
                    if "TEXT" in ctype or "BLOB" in ctype:
                        col_expr = f"`{actual_c}`(10)"
                    elif ctype.startswith(("CHAR", "VARCHAR")):
                        m = re.search(r"\((\d+)\)", ctype)
                        vlen = int(m.group(1)) if m else 20
                        col_expr = f"`{actual_c}`(10)" if vlen > 20 else f"`{actual_c}`"
                    else:
                        col_expr = f"`{actual_c}`"

                    cur.execute(f"ALTER TABLE `{tbl_toko}` ADD INDEX `{idx_name}` ({col_expr})")
                    leading_cols.add(cl)
                    added.append(f"{idx_name}({actual_c})")

                if added:
                    try:
                        target_conn.commit()
                    except Exception:
                        pass
                    self.log_console(f"[INDEX MASTER TOKO] `{tbl_toko}` tanpa index -> ditambahkan: {', '.join(added)}")
        except Exception as idx_err:
            if "1061" not in str(idx_err):
                self.log_console(f"[INFO] Cek index `{tbl_toko}`: {idx_err}")

    def _fetch_valid_stores_for_yymm(self, target_conn, yymm):
        tbl_toko = f"toko{yymm}"
        with target_conn.cursor() as cur:
            try:
                cur.execute(f"SELECT * FROM `{tbl_toko}` LIMIT 1")
            except pymysql.err.ProgrammingError as pe:
                if pe.args and pe.args[0] == 1146:
                    return None
                raise

            cols = [desc[0] for desc in (cur.description or [])]
            cols_lower = {c.lower(): c for c in cols}

            col_toko = None
            for cand in ("toko", "kdtk", "kode_toko", "kodetoko", "shop"):
                if cand in cols_lower:
                    col_toko = cols_lower[cand]
                    break

            col_nama = None
            for cand in ("namatoko", "nama_toko", "nama", "store_name"):
                if cand in cols_lower:
                    col_nama = cols_lower[cand]
                    break

            if not col_toko:
                return None

            self._ensure_tokothnbln_indexes(target_conn, tbl_toko, col_toko)

            if col_nama:
                cur.execute(
                    f"SELECT `{col_toko}` AS kd, `{col_nama}` AS nm FROM `{tbl_toko}` "
                    f"WHERE `{col_toko}` IS NOT NULL AND `{col_toko}` != '' ORDER BY `{col_toko}` ASC"
                )
            else:
                cur.execute(
                    f"SELECT `{col_toko}` AS kd, '' AS nm FROM `{tbl_toko}` "
                    f"WHERE `{col_toko}` IS NOT NULL AND `{col_toko}` != '' ORDER BY `{col_toko}` ASC"
                )

            res = {}
            for r in cur.fetchall():
                kd = str(r["kd"]).strip().upper()
                nm = str(r["nm"] or "").strip()
                if kd:
                    res[kd] = nm
            return res

    def refresh_store_dropdown_async(self):
        tgl_str = self.ent_tgl_dari.get().strip()
        threading.Thread(target=self._worker_refresh_store_dropdown, args=(tgl_str,), daemon=True).start()

    def _worker_refresh_store_dropdown(self, tgl_str):
        try:
            try:
                dt_obj = datetime.strptime(tgl_str, "%Y-%m-%d").date()
            except Exception:
                dt_obj = date.today() - timedelta(days=1)

            yymm = dt_obj.strftime("%y%m")
            ctrl_conn = self.get_control_conn()
            with ctrl_conn.cursor() as cur:
                cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                sql_cfg = cur.fetchone()
            self._safe_close(ctrl_conn)

            if not sql_cfg:
                return

            t_conn = _pymysql_connect_compat(
                host=sql_cfg["host"],
                port=int(sql_cfg["port"]),
                user=sql_cfg["user"],
                password=sql_cfg["pass"],
                database=sql_cfg["database_name"],
                charset="utf8mb4",
                connect_timeout=15,
                read_timeout=20,
                cursorclass=pymysql.cursors.DictCursor
            )
            store_map = self._fetch_valid_stores_for_yymm(t_conn, yymm)
            self._safe_close(t_conn)

            def _apply_dropdown():
                current_sel = self.cmb_filter_toko.get().strip()
                self.store_dropdown_map.clear()
                self.store_code_to_label.clear()
                items = ["Semua Toko"]
                if store_map:
                    for kd, nm in store_map.items():
                        label = f"{kd} - {nm}" if nm else kd
                        self.store_dropdown_map[label] = kd
                        self.store_code_to_label[kd.upper()] = label
                        items.append(label)
                self.all_store_dropdown_items = items
                self.cmb_filter_toko.configure(values=items)
                if current_sel in items:
                    self.cmb_filter_toko.set(current_sel)
                elif current_sel.upper() in self.store_code_to_label:
                    self.cmb_filter_toko.set(self.store_code_to_label[current_sel.upper()])
                else:
                    self.cmb_filter_toko.current(0)

            self.after(0, _apply_dropdown)
        except Exception as e:
            self.log_console(f"[INFO] Dropdown toko (tokothnbln): {e}")

    def _get_store_popdown_widgets(self):
        try:
            popdown = self.tk.call("ttk::combobox::PopdownWindow", self.cmb_filter_toko._w)
            lb = f"{popdown}.f.l"
            return popdown, lb
        except Exception:
            return None, None

    def _bind_store_popdown_listbox(self):
        """Pasang listener ketik pada popdown listbox agar ketik saat dropdown terbuka juga langsung melompat."""
        popdown, lb = self._get_store_popdown_widgets()
        if not lb:
            return
        try:
            cmd_name = self.register(self._on_popdown_listbox_keypress)
            self.tk.call("bind", lb, "<KeyPress>", f"+{cmd_name} %K %A")
        except Exception:
            pass

    def _on_popdown_listbox_keypress(self, keysym, char):
        if keysym in ("Up", "Down", "Prior", "Next", "Home", "End", "Return", "KP_Enter", "Escape"):
            if keysym in ("Return", "KP_Enter"):
                self.after(10, self._on_store_dropdown_enter)
            return
        if keysym == "BackSpace":
            cur = self.cmb_filter_toko.get()
            self.cmb_filter_toko.delete(0, "end")
            if cur:
                self.cmb_filter_toko.insert(0, cur[:-1])
            self.cmb_filter_toko.focus_set()
            self.cmb_filter_toko.icursor("end")
            self._jump_store_dropdown_to_query(open_if_closed=False)
            return
        if char and char.isprintable():
            cur = self.cmb_filter_toko.get()
            if cur == "Semua Toko":
                cur = ""
            self.cmb_filter_toko.delete(0, "end")
            self.cmb_filter_toko.insert(0, cur + char)
            self.cmb_filter_toko.focus_set()
            self.cmb_filter_toko.icursor("end")
            self._jump_store_dropdown_to_query(open_if_closed=False)

    def _on_store_dropdown_post(self):
        self.cmb_filter_toko.configure(values=self.all_store_dropdown_items)
        self.after(10, lambda: self._jump_store_dropdown_to_query(open_if_closed=False))

    def _find_matching_store_index(self, query_text):
        q = (query_text or "").strip().upper()
        if not q or q == "SEMUA TOKO":
            return 0
        # 1. Prioritas cocok awalan kode toko (misal: T2UY -> T2UY - GELITING - SIKKA)
        for idx, item in enumerate(self.all_store_dropdown_items):
            if idx == 0:
                continue
            if item.upper().startswith(q):
                return idx
        # 2. Fallback cocok bagian nama toko (misal: GELITING)
        for idx, item in enumerate(self.all_store_dropdown_items):
            if idx == 0:
                continue
            if q in item.upper():
                return idx
        return None

    def _jump_store_dropdown_to_query(self, open_if_closed=True):
        typed = self.cmb_filter_toko.get().strip()
        idx = self._find_matching_store_index(typed)
        if idx is None:
            self._highlighted_store_item = None
            return

        self._highlighted_store_item = self.all_store_dropdown_items[idx]
        popdown, lb = self._get_store_popdown_widgets()
        if not popdown or not lb:
            return

        try:
            is_mapped = bool(int(self.tk.call("winfo", "ismapped", popdown)))
            if not is_mapped and open_if_closed:
                self.tk.call("ttk::combobox::Post", self.cmb_filter_toko._w)
                self.cmb_filter_toko.focus_set()
                self.cmb_filter_toko.icursor("end")

            self.tk.call(lb, "selection", "clear", 0, "end")
            self.tk.call(lb, "selection", "set", idx)
            self.tk.call(lb, "activate", idx)
            self.tk.call(lb, "see", idx)
        except Exception:
            pass

    def _on_store_dropdown_keyrelease(self, event):
        if event.keysym in (
            "Up", "Down", "Prior", "Next", "Left", "Right",
            "Return", "KP_Enter", "Escape", "Tab",
            "Home", "End", "Shift_L", "Shift_R", "Control_L", "Control_R", "Alt_L", "Alt_R"
        ):
            return
        self._jump_store_dropdown_to_query(open_if_closed=True)

    def _on_store_dropdown_enter(self, _event=None):
        if self._highlighted_store_item:
            self.cmb_filter_toko.set(self._highlighted_store_item)
            self.cmb_filter_toko.icursor("end")
        else:
            self._on_store_dropdown_commit()
        try:
            self.tk.call("ttk::combobox::Unpost", self.cmb_filter_toko._w)
        except Exception:
            pass
        return "break"

    def _on_store_dropdown_selected(self, _event=None):
        self._highlighted_store_item = self.cmb_filter_toko.get().strip()

    def _on_store_dropdown_commit(self, _event=None):
        val = self.cmb_filter_toko.get().strip()
        if not val or val.lower() == "semua toko":
            self.cmb_filter_toko.set("Semua Toko")
            self._highlighted_store_item = "Semua Toko"
            return
        if val in self.store_dropdown_map:
            self._highlighted_store_item = val
            return
        idx = self._find_matching_store_index(val)
        if idx is not None and idx > 0:
            matched = self.all_store_dropdown_items[idx]
            self.cmb_filter_toko.set(matched)
            self._highlighted_store_item = matched

    def _get_selected_store_code(self):
        val = self.cmb_filter_toko.get().strip()
        if not val or val.lower() == "semua toko":
            return ""
        if val in self.store_dropdown_map:
            return self.store_dropdown_map[val]
        return val.split(" - ")[0].strip().upper()

    # =========================================================================
    # MONITOR PER TABLE SQL
    # =========================================================================
    def refresh_per_table_monitor_async(self):
        tgl_dari_str = self.ent_tgl_dari.get().strip()
        tgl_sampai_str = self.ent_tgl_sampai.get().strip()
        refresh_args = (tgl_dari_str, tgl_sampai_str)
        with self._monitor_refresh_lock:
            if self._monitor_refresh_running:
                self._monitor_refresh_pending = refresh_args
                return
            self._monitor_refresh_running = True
        threading.Thread(
            target=self._worker_refresh_per_table_monitor,
            args=refresh_args,
            daemon=True
        ).start()
  
    def _build_monitor_table_targets(self, rules, dt_dari, dt_sampai):
        """Menghasilkan daftar unik (nama_table, is_monthly_or_static, d1_filter, d2_filter, tgl_label)."""
        if dt_sampai < dt_dari:
            dt_dari, dt_sampai = dt_sampai, dt_dari

        total_days = min((dt_sampai - dt_dari).days + 1, 62)
        date_list = [dt_dari + timedelta(days=i) for i in range(total_days)]
        d1_all = dt_dari.strftime("%Y-%m-%d")
        d2_all = dt_sampai.strftime("%Y-%m-%d")
        range_label = d1_all if dt_dari == dt_sampai else f"{dt_dari.strftime('%d/%m')}..{dt_sampai.strftime('%d/%m')}"

        targets = []
        seen = set()

        for r in rules:
            if _is_file_t_rule(r.get("nama_file")):
                continue
            raw_pat = r["nama_table"].strip()
            pat_low = raw_pat.lower()
            is_daily_pat = ("thnblntgl" in pat_low) or ("tglblnthn" in pat_low)

            if is_daily_pat:
                for d_obj in date_list:
                    meta_d = {
                        "yymmdd": d_obj.strftime("%y%m%d"),
                        "ddmmyy": d_obj.strftime("%d%m%y"),
                        "yymm": d_obj.strftime("%y%m"),
                        "mmyy": d_obj.strftime("%m%y"),
                        "mmdd": d_obj.strftime("%m%d"),
                        "ddmm": d_obj.strftime("%d%m"),
                    }
                    tbl_name = sanitize_identifier(resolve_pattern(raw_pat, meta_d))
                    d_str = d_obj.strftime("%Y-%m-%d")
                    key = (tbl_name.lower(), d_str, d_str)
                    if key not in seen:
                        seen.add(key)
                        targets.append((tbl_name, False, d_str, d_str, d_str))
            else:
                for d_obj in date_list:
                    meta_d = {
                        "yymmdd": d_obj.strftime("%y%m%d"),
                        "ddmmyy": d_obj.strftime("%d%m%y"),
                        "yymm": d_obj.strftime("%y%m"),
                        "mmyy": d_obj.strftime("%m%y"),
                        "mmdd": d_obj.strftime("%m%d"),
                        "ddmm": d_obj.strftime("%d%m"),
                    }
                    tbl_name = sanitize_identifier(resolve_pattern(raw_pat, meta_d))
                    # Hitung batas tanggal dalam bulan tersebut yang beririsan dengan [dt_dari, dt_sampai]
                    m_start = d_obj.replace(day=1)
                    m_end = d_obj.replace(day=calendar.monthrange(d_obj.year, d_obj.month)[1])
                    eff_d1 = max(dt_dari, m_start).strftime("%Y-%m-%d")
                    eff_d2 = min(dt_sampai, m_end).strftime("%Y-%m-%d")
                    eff_lbl = eff_d1 if eff_d1 == eff_d2 else f"{eff_d1[8:10]}/{eff_d1[5:7]}..{eff_d2[8:10]}/{eff_d2[5:7]}"

                    key = (tbl_name.lower(), eff_d1, eff_d2)
                    if key not in seen:
                        seen.add(key)
                        targets.append((tbl_name, True, eff_d1, eff_d2, eff_lbl))

        return targets, range_label

    def _query_monitor_table_counts(
        self, tcur, tbl_name, is_monthly, q_d1, q_d2, table_cols_cache, log_stats
    ):
        key_l = tbl_name.lower()
        if key_l not in table_cols_cache:
            tcur.execute(f"SHOW COLUMNS FROM `{tbl_name}`")
            table_cols_cache[key_l] = tcur.fetchall()
        col_rows = table_cols_cache[key_l]
        col_map_upper = {cr["Field"].upper(): cr["Field"] for cr in col_rows}
        type_map = {cr["Field"]: cr["Type"].upper() for cr in col_rows}

        store_col = next(
            (col_map_upper[cand] for cand in STORE_COL_CANDIDATES if cand in col_map_upper),
            None,
        )
        date_col = None
        date_type = ""
        for cand_dt in DATE_COL_CANDIDATES:
            actual_dt = col_map_upper.get(cand_dt)
            if actual_dt:
                dt_type = type_map[actual_dt]
                if dt_type.startswith(("DATE", "DATETIME", "TIMESTAMP")):
                    date_col = actual_dt
                    date_type = dt_type
                    break
        if not date_col:
            for cr in col_rows:
                dt_type = cr["Type"].upper()
                if dt_type.startswith(("DATE", "DATETIME", "TIMESTAMP")):
                    date_col = cr["Field"]
                    date_type = dt_type
                    break
        if not date_col:
            for cr in col_rows:
                dt_type = cr["Type"].upper()
                if is_date_column_name(cr["Field"]) and _is_text_sql_type(dt_type):
                    date_col = cr["Field"]
                    date_type = dt_type
                    break

        sel_toko = f"COUNT(DISTINCT `{store_col}`)" if store_col else "0"
        is_daily_ttd = (
            key_l.startswith("ttd_")
            and bool(re.search(r"(?<!\d)\d{6}$", key_l))
        )
        if key_l.startswith("wt_") or is_daily_ttd:
            tcur.execute(
                f"SELECT {sel_toko} AS jml_toko, COUNT(*) AS total_baris "
                f"FROM `{tbl_name}`"
            )
        elif date_col:
            if date_type == "DATE":
                tcur.execute(
                    f"SELECT {sel_toko} AS jml_toko, COUNT(*) AS total_baris "
                    f"FROM `{tbl_name}` WHERE `{date_col}` BETWEEN %s AND %s",
                    (q_d1, q_d2)
                )
            elif date_type.startswith(("DATETIME", "TIMESTAMP")):
                tcur.execute(
                    f"SELECT {sel_toko} AS jml_toko, COUNT(*) AS total_baris "
                    f"FROM `{tbl_name}` WHERE `{date_col}` >= %s "
                    f"AND `{date_col}` < DATE_ADD(%s, INTERVAL 1 DAY)",
                    (q_d1, q_d2)
                )
            elif _is_text_sql_type(date_type):
                date_predicate = _text_date_range_predicate(date_col)
                period_params = (q_d1, q_d2) * (1 + len(MYSQL_TEXT_DATE_FORMATS))
                tcur.execute(
                    f"SELECT {sel_toko} AS jml_toko, COUNT(*) AS total_baris "
                    f"FROM `{tbl_name}` WHERE ({date_predicate})",
                    period_params
                )
            else:
                tcur.execute(
                    f"SELECT {sel_toko} AS jml_toko, COUNT(*) AS total_baris "
                    f"FROM `{tbl_name}` WHERE `{date_col}` BETWEEN %s AND %s",
                    (q_d1, q_d2)
                )
        elif is_monthly:
            stats = log_stats.get(key_l, {})
            return int(stats.get("jml_toko") or 0), int(stats.get("total_baris") or 0)
        else:
            tcur.execute(
                f"SELECT {sel_toko} AS jml_toko, COUNT(*) AS total_baris "
                f"FROM `{tbl_name}`"
            )

        count_row = tcur.fetchone() or {}
        store_count = int(count_row.get("jml_toko") or 0)
        row_count = int(count_row.get("total_baris") or 0)

        if store_col and store_col.upper() == "TOKO":
            stats = log_stats.get(key_l, {})
            if int(stats.get("jml_toko") or 0) > 0 and row_count == int(stats.get("total_baris") or -1):
                store_count = int(stats["jml_toko"])
        return store_count, row_count

    def _worker_refresh_per_table_monitor(self, tgl_dari_str, tgl_sampai_str):
        try:
            try:
                dt_dari = datetime.strptime(tgl_dari_str, "%Y-%m-%d").date()
            except Exception:
                dt_dari = date.today() - timedelta(days=1)
            try:
                dt_sampai = datetime.strptime(tgl_sampai_str, "%Y-%m-%d").date()
            except Exception:
                dt_sampai = dt_dari

            ctrl_conn = self.get_control_conn()
            with ctrl_conn.cursor() as cur:
                cur.execute("SELECT * FROM master_nama_file WHERE LOWER(uplod)='y' ORDER BY id ASC")
                rules = cur.fetchall()
                file_t_rules = [r for r in rules if _is_file_t_rule(r.get("nama_file"))]
                cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                sql_cfg = cur.fetchone()

                cur.execute("""
                    SELECT nama_table,
                           COUNT(DISTINCT kode_toko) AS jml_toko,
                           COALESCE(SUM(jumlah_baris), 0) AS total_baris
                    FROM log_upload
                    WHERE status = 'SUCCESS' AND tgl_data BETWEEN %s AND %s
                    GROUP BY nama_table
                """, (dt_dari.strftime("%Y-%m-%d"), dt_sampai.strftime("%Y-%m-%d")))
                log_stats = {r["nama_table"].lower(): r for r in cur.fetchall()}
                file_t_logs = []
                if file_t_rules:
                    month_start = min(dt_dari, dt_sampai).replace(day=1)
                    max_date = max(dt_dari, dt_sampai)
                    month_end = max_date.replace(
                        day=calendar.monthrange(max_date.year, max_date.month)[1]
                    )
                    cur.execute("""
                        SELECT nama_file_zip, nama_table, kode_toko, jumlah_baris
                        FROM log_upload
                        WHERE status = 'SUCCESS'
                          AND tgl_data BETWEEN %s AND %s
                          AND nama_file_zip LIKE '________.___'
                    """, (month_start.strftime("%Y-%m-%d"), month_end.strftime("%Y-%m-%d")))
                    file_t_logs = cur.fetchall()
            self._safe_close(ctrl_conn)

            file_t_stats = {}
            file_t_targets = {}
            for log_row in file_t_logs:
                meta = parse_file_t_filename(log_row["nama_file_zip"])
                if not meta or meta["period_end"] < min(dt_dari, dt_sampai) or meta["tgl_obj"] > max(dt_dari, dt_sampai):
                    continue
                expected_tables = {
                    sanitize_identifier(resolve_pattern(rule["nama_table"], meta)).lower()
                    for rule in file_t_rules
                }
                table_key = log_row["nama_table"].lower()
                if table_key not in expected_tables:
                    continue

                stat = file_t_stats.setdefault(table_key, {"stores": set(), "total_baris": 0})
                stat["stores"].add(log_row["kode_toko"])
                stat["total_baris"] += int(log_row["jumlah_baris"] or 0)

                period_start = max(min(dt_dari, dt_sampai), meta["tgl_obj"])
                period_end = min(max(dt_dari, dt_sampai), meta["period_end"])
                d1 = period_start.strftime("%Y-%m-%d")
                d2 = period_end.strftime("%Y-%m-%d")
                label = d1 if d1 == d2 else f"{d1[8:10]}/{d1[5:7]}..{d2[8:10]}/{d2[5:7]}"
                file_t_targets[(table_key, d1, d2)] = (
                    log_row["nama_table"], True, d1, d2, label
                )

            for table_key, stat in file_t_stats.items():
                log_stats[table_key] = {
                    "jml_toko": len(stat["stores"]),
                    "total_baris": stat["total_baris"],
                }

            regular_rules = [r for r in rules if not _is_file_t_rule(r.get("nama_file"))]
            table_targets, _ = self._build_monitor_table_targets(regular_rules, dt_dari, dt_sampai)
            existing_target_keys = {(t[0].lower(), t[2], t[3]) for t in table_targets}
            table_targets.extend(
                target for key, target in file_t_targets.items()
                if key not in existing_target_keys
            )
            unique_tbl_names = list(dict.fromkeys(t[0] for t in table_targets))

            table_db_sizes = {}
            table_cols_cache = {}
            live_table_counts = {}

            if sql_cfg and unique_tbl_names:
                try:
                    t_conn = _pymysql_connect_compat(
                        host=sql_cfg["host"],
                        port=int(sql_cfg["port"]),
                        user=sql_cfg["user"],
                        password=sql_cfg["pass"],
                        database=sql_cfg["database_name"],
                        charset="utf8mb4",
                        connect_timeout=8,
                        read_timeout=30,
                        cursorclass=pymysql.cursors.DictCursor
                    )
                    placeholders = ", ".join(["%s"] * len(unique_tbl_names))
                    with t_conn.cursor() as tcur:
                        tcur.execute(f"""
                            SELECT TABLE_NAME, (COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0)) AS total_bytes
                            FROM information_schema.TABLES
                            WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN ({placeholders})
                        """, (sql_cfg["database_name"], *unique_tbl_names))
                        for r in tcur.fetchall():
                            table_db_sizes[r["TABLE_NAME"].lower()] = int(r["total_bytes"] or 0)

                        for tbl_name, is_monthly, q_d1, q_d2, _ in table_targets:
                            key_l = tbl_name.lower()
                            if key_l not in table_db_sizes:
                                continue
                            try:
                                live_table_counts[(key_l, q_d1, q_d2)] = (
                                    self._query_monitor_table_counts(
                                        tcur, tbl_name, is_monthly, q_d1, q_d2,
                                        table_cols_cache, log_stats
                                    )
                                )
                            except Exception as table_err:
                                self.log_console(
                                    f"[WARN] Gagal hitung monitor tabel `{tbl_name}`: {table_err}"
                                )

                    self._safe_close(t_conn)
                except Exception as mon_err:
                    self.log_console(f"[WARN] Query hitung aktual tabel SQL: {mon_err}")

            rows_to_render = []
            for tbl_name, _, q_d1, q_d2, tgl_lbl in table_targets:
                key_l = tbl_name.lower()
                if (key_l, q_d1, q_d2) in live_table_counts:
                    jml_toko, tot_baris = live_table_counts[(key_l, q_d1, q_d2)]
                else:
                    st = log_stats.get(key_l, {})
                    jml_toko = int(st.get("jml_toko", 0))
                    tot_baris = int(st.get("total_baris", 0))
                db_bytes = table_db_sizes.get(key_l, 0)

                rows_to_render.append((
                    tbl_name,
                    tgl_lbl,
                    f"{jml_toko} toko",
                    f"{tot_baris:,}",
                    format_bytes(db_bytes) if db_bytes > 0 else "-",
                    (jml_toko > 0 or tot_baris > 0)
                ))

            def _update_tree():
                for item in self.tree_per_table.get_children():
                    self.tree_per_table.delete(item)
                for idx, row_data in enumerate(rows_to_render):
                    vals = row_data[:5]
                    has_data = row_data[5]
                    tag = "filled" if has_data else ("even" if idx % 2 else "odd")
                    self.tree_per_table.insert("", "end", values=vals, tags=(tag,))
                self.lbl_table_summary_info.configure(
                    text=f"Periode {dt_dari.strftime('%d %b %Y')} s/d {dt_sampai.strftime('%d %b %Y')} ({len(rows_to_render)} tabel aktif):"
                )

            self.after(0, _update_tree)
        except Exception as e:
            self.log_console(f"[WARN] Gagal refresh monitor per tabel: {e}")
        finally:
            with self._monitor_refresh_lock:
                pending_args = self._monitor_refresh_pending
                self._monitor_refresh_pending = None
                if pending_args is None:
                    self._monitor_refresh_running = False
            if pending_args is not None:
                threading.Thread(
                    target=self._worker_refresh_per_table_monitor,
                    args=pending_args,
                    daemon=True
                ).start()

    def optimize_active_tables_async(self):
        tgl_dari_str = self.ent_tgl_dari.get().strip()
        tgl_sampai_str = self.ent_tgl_sampai.get().strip()
        threading.Thread(
            target=self._worker_optimize_active_tables,
            args=(tgl_dari_str, tgl_sampai_str),
            daemon=True
        ).start()

    def _worker_optimize_active_tables(self, tgl_dari_str, tgl_sampai_str):
        t_conn = None
        try:
            try:
                dt_dari = datetime.strptime(tgl_dari_str, "%Y-%m-%d").date()
            except Exception:
                dt_dari = date.today() - timedelta(days=1)
            try:
                dt_sampai = datetime.strptime(tgl_sampai_str, "%Y-%m-%d").date()
            except Exception:
                dt_sampai = dt_dari

            ctrl_conn = self.get_control_conn()
            with ctrl_conn.cursor() as cur:
                cur.execute("SELECT * FROM master_nama_file WHERE LOWER(uplod)='y' ORDER BY id ASC")
                rules = cur.fetchall()
                cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                sql_cfg = cur.fetchone()
            self._safe_close(ctrl_conn)

            if not sql_cfg:
                return

            table_targets, _ = self._build_monitor_table_targets(rules, dt_dari, dt_sampai)
            unique_tbl_names = list(dict.fromkeys(t[0] for t in table_targets))

            target_db = sanitize_identifier(sql_cfg["database_name"], "db_retail_data")
            t_conn = self._open_target_conn(sql_cfg, target_db=target_db)

            # 1. Optimasi index tokothnbln pada bulan terkait
            yymm_set = {dt_dari.strftime("%y%m"), dt_sampai.strftime("%y%m")}
            for ym in sorted(yymm_set):
                self._fetch_valid_stores_for_yymm(t_conn, ym)

            # 2. Optimasi tipe kolom relasi & index pada seluruh tabel aktif
            optimized_cnt = 0
            with t_conn.cursor() as cur:
                for tbl_name in unique_tbl_names:
                    cur.execute("SHOW TABLES LIKE %s", (tbl_name,))
                    if not cur.fetchone():
                        continue

                    self._ensure_special_date_text_columns(cur, tbl_name)
                    cur.execute(f"SHOW COLUMNS FROM `{tbl_name}`")
                    col_rows = cur.fetchall()
                    active_col_types = {r["Field"]: r["Type"].upper() for r in col_rows}
                    all_cols = list(active_col_types.keys())

                    # Seragamkan tipe kolom relasi (CHAR(4), INT(8), DATE) jika masih VARCHAR lebar
                    modify_clauses = []
                    for cname, ctype in list(active_col_types.items()):
                        fixed_t = _fixed_column_type_for_table(tbl_name, cname)
                        if fixed_t and ctype.startswith("VARCHAR") and fixed_t.startswith(("CHAR", "INT", "DATE")):
                            modify_clauses.append(f"MODIFY COLUMN `{cname}` {fixed_t} NULL")
                            active_col_types[cname] = fixed_t

                    if modify_clauses:
                        try:
                            cur.execute(f"ALTER TABLE `{tbl_name}` {', '.join(modify_clauses)}")
                            self.log_console(f"[OPTIMASI TIPE] `{tbl_name}`: {', '.join(modify_clauses)}")
                        except Exception as mod_err:
                            self.log_console(f"[INFO] Lewati ubah tipe `{tbl_name}`: {mod_err}")

                    store_col = next(
                        (c for cand in STORE_COL_CANDIDATES for c in all_cols if c.upper() == cand),
                        None
                    )
                    date_col = next(
                        (c for cand in DATE_COL_CANDIDATES for c in all_cols if c.upper() == cand),
                        None
                    )
                    self._ensure_join_indexes(cur, tbl_name, all_cols, active_col_types, store_col, date_col, minimal=False)
                    optimized_cnt += 1

            t_conn.commit()
            self._safe_close(t_conn)
            t_conn = None
            self.refresh_per_table_monitor_async()
            self.log_console(f"[OPTIMASI SELESAI] {optimized_cnt} tabel & master tokothnbln telah dioptimasi.")
            self.after(0, lambda: messagebox.showinfo("Optimasi Selesai", f"Optimasi tipe kolom relasi & index selesai untuk {optimized_cnt} tabel aktif + tokothnbln."))
        except Exception as e:
            self.log_console(f"[ERROR] Gagal optimasi tabel: {e}")
        finally:
            self._safe_close(t_conn)

    # =========================================================================
    # REALTIME WATCHERS (WINDOWS KERNEL EVENT LOKAL + SMART ADAPTIVE FTP)
    # =========================================================================
    def _start_realtime_watchers(self):
        self._stop_realtime_watchers()
        self._local_watch_stop_evt.clear()

        def _spawn():
            try:
                conn = self.get_control_conn()
                with conn.cursor() as cur:
                    cur.execute("SELECT * FROM master_ftp WHERE LOWER(is_active)='y' ORDER BY id ASC")
                    active_srcs = cur.fetchall()
                self._safe_close(conn)
            except Exception:
                return

            for src in active_srcs:
                tipe = (src.get("tipe_sumber") or "FTP").upper()
                if tipe == "LOKAL" and os.name == "nt":
                    folder = src["direktori"]
                    if os.path.isdir(folder):
                        t = threading.Thread(
                            target=self._local_folder_event_loop,
                            args=(src["id"], src.get("nama_koneksi") or "Lokal", folder),
                            daemon=True
                        )
                        t.start()
                        self._local_watch_threads.append(t)
                elif tipe == "FTP":
                    t = threading.Thread(
                        target=self._ftp_smart_watch_loop,
                        args=(src,),
                        daemon=True
                    )
                    t.start()
                    self._local_watch_threads.append(t)

        threading.Thread(target=_spawn, daemon=True).start()

    def _stop_realtime_watchers(self):
        self._local_watch_stop_evt.set()
        self._local_watch_threads.clear()

    def _local_folder_event_loop(self, src_id, src_name, folder_path):
        """Windows Kernel Event Watcher: 0% CPU saat idle, reaksi instan (<100ms) saat file masuk."""
        kernel32 = ctypes.windll.kernel32
        FILE_NOTIFY_FLAGS = 0x00000001 | 0x00000008 | 0x00000010  # FILE_NAME | SIZE | LAST_WRITE
        INVALID_HANDLE = ctypes.c_void_p(-1).value
        WAIT_OBJECT_0 = 0x00000000

        h_change = kernel32.FindFirstChangeNotificationW(ctypes.c_wchar_p(folder_path), False, FILE_NOTIFY_FLAGS)
        if not h_change or h_change == INVALID_HANDLE:
            return

        try:
            baseline = scan_local_snapshot(folder_path)
            self._source_snapshots[src_id] = baseline
            self.log_console(
                f"[REALTIME LOKAL] {src_name}: baseline dibuat untuk {len(baseline)} file yang sudah ada."
            )
        except Exception as e:
            self.log_console(f"[WARN] Gagal membuat baseline watcher lokal {src_name}: {e}")
            kernel32.FindCloseChangeNotification(h_change)
            return

        debounce_deadline = 0.0
        try:
            while not self._local_watch_stop_evt.is_set() and self.var_auto_watch.get():
                wait_ms = 250 if debounce_deadline > 0 else 600
                res = kernel32.WaitForSingleObject(h_change, wait_ms)
                if res == WAIT_OBJECT_0:
                    debounce_deadline = time.monotonic() + 1.5
                    kernel32.FindNextChangeNotification(h_change)
                elif debounce_deadline > 0 and time.monotonic() >= debounce_deadline:
                    debounce_deadline = 0.0
                    try:
                        new_snap = scan_local_snapshot(folder_path)
                        old_snap = self._source_snapshots.get(src_id, {})
                        changed = {fn for fn, sig in new_snap.items() if old_snap.get(fn) != sig}
                        if changed:
                            self.log_console(f"[REALTIME LOKAL] {src_name}: terdeteksi {len(changed)} file baru/berubah.")
                            self._pending_changed_files.update(changed)
                            if self.is_running:
                                self._retrigger_after_current = True
                            else:
                                self.after(0, lambda: self.start_upload(is_auto=True, use_pending_only=True))
                    except Exception as e:
                        self.log_console(f"[WARN] Watcher lokal {src_name}: {e}")
        finally:
            kernel32.FindCloseChangeNotification(h_change)

    def _ftp_smart_watch_loop(self, scfg):
        """Watcher FTP adaptif dengan koneksi persisten: responsif saat file masuk, hemat resource saat sepi."""
        sid = scfg["id"]
        src_name = scfg.get("nama_koneksi") or "FTP"
        ftp_watch = None
        idle_delay = 4.0

        try:
            while not self._local_watch_stop_evt.is_set() and self.var_auto_watch.get():
                if self.is_running:
                    self._local_watch_stop_evt.wait(1.5)
                    continue
                try:
                    if ftp_watch is None:
                        ftp_watch = FTP()
                        ftp_watch.connect(scfg["host"], int(scfg["port"]), timeout=15)
                        ftp_watch.login(scfg["user"], scfg["pass"])
                    else:
                        ftp_watch.voidcmd("NOOP")

                    new_snap = scan_ftp_snapshot(ftp_watch, scfg["direktori"])
                    old_snap = self._source_snapshots.get(sid)

                    if old_snap is None:
                        self._source_snapshots[sid] = new_snap
                    else:
                        changed = {fn for fn, sig in new_snap.items() if old_snap.get(fn) != sig}
                        if changed:
                            idle_delay = 3.0
                            self._pending_changed_files.update(changed)
                            self.log_console(f"[REALTIME FTP] {src_name}: terdeteksi {len(changed)} file baru/berubah.")
                            if self.is_running:
                                self._retrigger_after_current = True
                            else:
                                self.after(0, lambda: self.start_upload(is_auto=True, use_pending_only=True))
                        else:
                            idle_delay = min(idle_delay + 3.0, 25.0)
                except Exception:
                    self._safe_close(ftp_watch)
                    ftp_watch = None
                    idle_delay = 10.0

                self._local_watch_stop_evt.wait(idle_delay)
        finally:
            self._safe_close(ftp_watch)

    def _toggle_auto_watch(self):
        if self.var_auto_watch.get():
            self._source_snapshots.clear()
            self._pending_changed_files.clear()
            self.lbl_auto_countdown.configure(
                text="Realtime: Aktif (Siaga)",
                bg=FLUENT["success_tint"], fg=FLUENT["success_fg"], highlightbackground="#A7E3A5"
            )
            self.log_console(
                "[REALTIME] Pemantauan otomatis aktif. File yang sudah ada dijadikan baseline; "
                "upload otomatis dimulai saat ada file baru/berubah. Gunakan Mulai Upload untuk sinkronisasi awal."
            )
            self._start_realtime_watchers()
        else:
            self._stop_realtime_watchers()
            self.lbl_auto_countdown.configure(
                text="Realtime: Nonaktif",
                bg=FLUENT["subtle"], fg=FLUENT["fg_muted"], highlightbackground=FLUENT["stroke"]
            )
            self.log_console("[REALTIME] Pemantauan otomatis dimatikan.")

    def _auto_watch_tick(self):
        try:
            today_now = date.today()
            if today_now != self.last_known_today:
                old_h1 = (self.last_known_today - timedelta(days=1)).strftime("%Y-%m-%d")
                new_h1 = (today_now - timedelta(days=1)).strftime("%Y-%m-%d")
                self.last_known_today = today_now
                self._source_snapshots.clear()
                if self.var_auto_rollover_h1.get():
                    if self.ent_tgl_dari.get().strip() == old_h1:
                        self.ent_tgl_dari.delete(0, "end")
                        self.ent_tgl_dari.insert(0, new_h1)
                    if self.ent_tgl_sampai.get().strip() == old_h1:
                        self.ent_tgl_sampai.delete(0, "end")
                        self.ent_tgl_sampai.insert(0, new_h1)
                    self.log_console(f"[AUTO] Ganti hari terdeteksi -> Tanggal filter diperbarui ke H-1 ({new_h1}).")
                    self.refresh_store_dropdown_async()
                    if self.var_auto_watch.get() and not self.is_running:
                        self.start_upload(is_auto=True, use_pending_only=False)

            if self.var_auto_watch.get():
                if self.is_running:
                    self.lbl_auto_countdown.configure(
                        text="Realtime: Menyinkronkan...",
                        bg=FLUENT["brand_tint"], fg=FLUENT["brand_fg"], highlightbackground="#C2DDF8"
                    )
                else:
                    self.lbl_auto_countdown.configure(
                        text="Realtime: Aktif (Siaga)",
                        bg=FLUENT["success_tint"], fg=FLUENT["success_fg"], highlightbackground="#A7E3A5"
                    )
        finally:
            self.after(1000, self._auto_watch_tick)

    def _flush_ui_buffers(self):
        try:
            if self._ui_log_buffer:
                chunk_logs = self._ui_log_buffer[:]
                self._ui_log_buffer.clear()
                self.txt_console.configure(state="normal")
                self.txt_console.insert("end", "".join(chunk_logs))
                line_count = int(self.txt_console.index("end-1c").split(".")[0])
                if line_count > 500:
                    self.txt_console.delete("1.0", f"{line_count - 400}.0")
                self.txt_console.see("end")
                self.txt_console.configure(state="disabled")

            if self._ui_monitor_buffer:
                chunk_rows = self._ui_monitor_buffer[-150:]
                self._ui_monitor_buffer.clear()
                for vals, tag in reversed(chunk_rows):
                    self.tree_monitor.insert("", 0, values=vals, tags=(tag,))
                children = self.tree_monitor.get_children()
                if len(children) > 300:
                    for old_item in children[300:]:
                        self.tree_monitor.delete(old_item)
        finally:
            self.after(120, self._flush_ui_buffers)

    def log_console(self, msg):
        ts = datetime.now().strftime("%H:%M:%S")
        self._ui_log_buffer.append(f"[{ts}] {msg}\n")

    def add_monitor_row(self, sumber, zip_name, toko, inner_name, table_name, rows, fsize_str, status):
        ts = datetime.now().strftime("%H:%M:%S")
        tag = "ERROR" if status.startswith("ERROR") else ("UPDATED" if status == "UPDATED" else "SUCCESS")
        self._ui_monitor_buffer.append(((ts, toko, inner_name, table_name, rows, status), tag))

    # =========================================================================
    # CRUD SUMBER (FTP & LOKAL)
    # =========================================================================
    def _on_source_type_changed(self, _event=None):
        tipe = self.cmb_ftp_tipe.get().strip().upper()
        is_local = (tipe == "LOKAL")
        field_state = "disabled" if is_local else "normal"

        for ent in (self.ent_ftp_host, self.ent_ftp_port, self.ent_ftp_user, self.ent_ftp_pass):
            ent.configure(state="normal")

        if is_local:
            if self.ent_ftp_dir.get().strip() == "/":
                self.ent_ftp_dir.delete(0, "end")
        else:
            if self.ent_ftp_port.get().strip() in ("", "0"):
                self.ent_ftp_port.delete(0, "end")
                self.ent_ftp_port.insert(0, "21")
            if not self.ent_ftp_dir.get().strip():
                self.ent_ftp_dir.insert(0, "/")

        for ent in (self.ent_ftp_host, self.ent_ftp_port, self.ent_ftp_user, self.ent_ftp_pass):
            ent.configure(state=field_state)

    def _browse_local_folder(self):
        folder = filedialog.askdirectory(title="Pilih Folder Sumber Data Harian")
        if not folder:
            return
        norm_path = os.path.normpath(folder)
        self.cmb_ftp_tipe.set("LOKAL")
        self._on_source_type_changed()
        self.ent_ftp_dir.delete(0, "end")
        self.ent_ftp_dir.insert(0, norm_path)
        if self.ent_ftp_nama.get().strip() in ("", "FTP Utama", "Sumber Baru"):
            self.ent_ftp_nama.delete(0, "end")
            self.ent_ftp_nama.insert(0, f"Lokal - {os.path.basename(norm_path) or norm_path}")

    def load_master_ftp_list(self):
        conn = self.get_control_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM master_ftp ORDER BY id ASC")
            rows = cur.fetchall()
        self._safe_close(conn)
        self._render_master_ftp_rows(rows)

    def on_select_master_ftp(self, _event):
        sel = self.tree_ftp.selection()
        if not sel:
            return
        fid = str(self.tree_ftp.item(sel[0], "values")[0])
        row = self.ftp_rows_cache.get(fid)
        if not row:
            return

        for ent in (self.ent_ftp_host, self.ent_ftp_port, self.ent_ftp_user, self.ent_ftp_pass):
            ent.configure(state="normal")

        self.var_ftp_id.set(fid)
        self.cmb_ftp_tipe.set((row.get("tipe_sumber") or "FTP").upper())
        self.ent_ftp_nama.delete(0, "end"); self.ent_ftp_nama.insert(0, row.get("nama_koneksi") or "")
        self.ent_ftp_host.delete(0, "end"); self.ent_ftp_host.insert(0, row["host"])
        self.ent_ftp_port.delete(0, "end"); self.ent_ftp_port.insert(0, str(row["port"]))
        self.ent_ftp_user.delete(0, "end"); self.ent_ftp_user.insert(0, row["user"])
        self.ent_ftp_pass.delete(0, "end"); self.ent_ftp_pass.insert(0, row["pass"])
        self.ent_ftp_dir.delete(0, "end"); self.ent_ftp_dir.insert(0, row["direktori"])
        self.cmb_ftp_active.set((row["is_active"] or "y").lower())
        self._on_source_type_changed()

    def clear_master_ftp_form(self):
        for ent in (self.ent_ftp_host, self.ent_ftp_port, self.ent_ftp_user, self.ent_ftp_pass):
            ent.configure(state="normal")

        self.var_ftp_id.set("")
        self.cmb_ftp_tipe.set("FTP")
        self.ent_ftp_nama.delete(0, "end"); self.ent_ftp_nama.insert(0, "Sumber Baru")
        self.ent_ftp_host.delete(0, "end")
        self.ent_ftp_port.delete(0, "end"); self.ent_ftp_port.insert(0, "21")
        self.ent_ftp_user.delete(0, "end")
        self.ent_ftp_pass.delete(0, "end")
        self.ent_ftp_dir.delete(0, "end"); self.ent_ftp_dir.insert(0, "/")
        self.cmb_ftp_active.set("y")
        self._on_source_type_changed()

    def save_master_ftp(self):
        tipe = self.cmb_ftp_tipe.get().strip().upper() or "FTP"
        nama = self.ent_ftp_nama.get().strip() or ("Folder Lokal" if tipe == "LOKAL" else "FTP Sumber")
        host = self.ent_ftp_host.get().strip() or ("LOCAL_DIR" if tipe == "LOKAL" else "")
        port = int(self.ent_ftp_port.get().strip() or (0 if tipe == "LOKAL" else 21))
        user = self.ent_ftp_user.get().strip() or ("local" if tipe == "LOKAL" else "")
        pwd = self.ent_ftp_pass.get()
        direk = self.ent_ftp_dir.get().strip() or "/"
        aktif = self.cmb_ftp_active.get().strip().lower()

        if tipe == "FTP" and (not host or not user):
            messagebox.showwarning("Validasi", "Untuk tipe FTP, Host dan User wajib diisi.")
            return
        if tipe == "LOKAL" and not direk:
            messagebox.showwarning("Validasi", "Untuk tipe LOKAL, Direktori / Path wajib diisi.")
            return

        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                if self.var_ftp_id.get():
                    cur.execute(
                        """UPDATE master_ftp
                           SET tipe_sumber=%s, nama_koneksi=%s, host=%s, port=%s, user=%s, pass=%s, direktori=%s, is_active=%s
                           WHERE id=%s""",
                        (tipe, nama, host, port, user, pwd, direk, aktif, int(self.var_ftp_id.get()))
                    )
                else:
                    cur.execute(
                        """INSERT INTO master_ftp (tipe_sumber, nama_koneksi, host, port, user, pass, direktori, is_active)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                        (tipe, nama, host, port, user, pwd, direk, aktif)
                    )
            self._safe_close(conn)
            self.load_master_ftp_list()
            if self.var_auto_watch.get():
                self._source_snapshots.clear()
                self._start_realtime_watchers()
            messagebox.showinfo("Sukses", f"Sumber [{tipe}] '{nama}' berhasil disimpan.")
        except Exception as e:
            messagebox.showerror("Error", f"Gagal menyimpan sumber: {e}")

    def delete_master_ftp(self):
        sel = self.tree_ftp.selection()
        if not sel:
            return
        if not messagebox.askyesno("Konfirmasi", "Hapus sumber data terpilih?"):
            return
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                for item in sel:
                    fid = int(self.tree_ftp.item(item, "values")[0])
                    cur.execute("DELETE FROM master_ftp WHERE id=%s", (fid,))
            self._safe_close(conn)
            self.clear_master_ftp_form()
            self.load_master_ftp_list()
            if self.var_auto_watch.get():
                self._start_realtime_watchers()
        except Exception as e:
            messagebox.showerror("Error", f"Gagal menghapus sumber: {e}")

    def test_single_ftp_form(self):
        tipe = self.cmb_ftp_tipe.get().strip().upper()
        host = self.ent_ftp_host.get().strip()
        port = int(self.ent_ftp_port.get().strip() or 21)
        user = self.ent_ftp_user.get().strip()
        pwd = self.ent_ftp_pass.get()
        direk = self.ent_ftp_dir.get().strip() or "/"

        def _worker():
            try:
                if tipe == "LOKAL":
                    if not os.path.isdir(direk):
                        raise FileNotFoundError(f"Direktori tidak ditemukan: {direk}")
                    items = os.listdir(direk)
                    self.after(0, lambda: messagebox.showinfo("Test Folder Lokal Berhasil", f"Direktori '{direk}' valid!\nDitemukan {len(items)} item."))
                else:
                    ftp = FTP()
                    ftp.connect(host, port, timeout=15)
                    ftp.login(user, pwd)
                    ftp.cwd(direk)
                    items = ftp.nlst()
                    self._safe_close(ftp)
                    self.after(0, lambda: messagebox.showinfo("Test FTP Berhasil", f"Berhasil login ke {host}:{port}\nDirektori '{direk}' berisi {len(items)} item."))
            except Exception as e:
                self.after(0, lambda: messagebox.showerror("Test Sumber Gagal", str(e)))

        threading.Thread(target=_worker, daemon=True).start()

    # =========================================================================
    # CRUD MASTER FILE, SQL, & LOGS
    # =========================================================================
    def load_master_files(self):
        conn = self.get_control_conn()
        with conn.cursor() as cur:
            rows = self._fetch_master_file_rows(cur)
        self._safe_close(conn)
        self._render_master_file_rows(rows)

    def on_select_master_file(self, _event):
        sel = self.tree_files.selection()
        if not sel:
            return
        vals = self.tree_files.item(sel[0], "values")
        self.var_mf_id.set(vals[0])
        self.ent_mf_file.delete(0, "end"); self.ent_mf_file.insert(0, vals[1])
        self.ent_mf_table.delete(0, "end"); self.ent_mf_table.insert(0, vals[2])
        self.cmb_mf_uplod.set(str(vals[3]).lower())
        self.cmb_mf_autodel.set(str(vals[4]).lower() if len(vals) > 4 else "n")
        self.ent_mf_retensi.delete(0, "end")
        self.ent_mf_retensi.insert(0, str(vals[5]) if len(vals) > 5 else "12")

    def clear_master_file_form(self):
        self.var_mf_id.set("")
        self.ent_mf_file.delete(0, "end")
        self.ent_mf_table.delete(0, "end")
        self.cmb_mf_uplod.set("y")
        self.cmb_mf_autodel.set("n")
        self.ent_mf_retensi.delete(0, "end")
        self.ent_mf_retensi.insert(0, "12")

    def save_master_file(self):
        nf = self.ent_mf_file.get().strip()
        nt = self.ent_mf_table.get().strip()
        up = self.cmb_mf_uplod.get().strip().lower()
        ad = self.cmb_mf_autodel.get().strip().lower()
        try:
            ret_bln = max(1, int(self.ent_mf_retensi.get().strip() or 12))
        except ValueError:
            messagebox.showwarning("Validasi", "Retensi bulan harus berupa angka bulat (minimal 1).")
            return

        if not nf or not nt:
            messagebox.showwarning("Validasi", "Nama file dan nama table wajib diisi.")
            return
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                cur.execute("SHOW COLUMNS FROM `master_nama_file`")
                existing_cols = {r["Field"].lower() for r in cur.fetchall()}
                if "auto_hapus" not in existing_cols:
                    cur.execute("ALTER TABLE `master_nama_file` ADD COLUMN `auto_hapus` CHAR(1) NOT NULL DEFAULT 'n' AFTER `uplod`")
                if "retensi_bulan" not in existing_cols:
                    cur.execute("ALTER TABLE `master_nama_file` ADD COLUMN `retensi_bulan` INT NOT NULL DEFAULT 12 AFTER `auto_hapus`")

                if self.var_mf_id.get():
                    cur.execute(
                        "UPDATE master_nama_file SET nama_file=%s, nama_table=%s, uplod=%s, auto_hapus=%s, retensi_bulan=%s WHERE id=%s",
                        (nf, nt, up, ad, ret_bln, int(self.var_mf_id.get()))
                    )
                else:
                    cur.execute(
                        "INSERT INTO master_nama_file (nama_file, nama_table, uplod, auto_hapus, retensi_bulan) VALUES (%s, %s, %s, %s, %s)",
                        (nf, nt, up, ad, ret_bln)
                    )
                conn.commit()
            self._safe_close(conn)
            self.clear_master_file_form()
            self.load_master_files()
            self.refresh_per_table_monitor_async()
        except Exception as e:
            messagebox.showerror("Error", f"Gagal menyimpan aturan file: {e}")

    def export_master_file_settings(self):
        path = filedialog.asksaveasfilename(
            title="Export Pengaturan Master Nama File",
            defaultextension=".json",
            initialfile="pengaturan_master_nama_file.json",
            filetypes=[("JSON", "*.json"), ("Semua file", "*.*")]
        )
        if not path:
            return

        conn = None
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                rows = self._fetch_master_file_rows(cur)
            settings = [
                {
                    "nama_file": row["nama_file"],
                    "nama_table": row["nama_table"],
                    "uplod": (row.get("uplod") or "y").lower(),
                    "auto_hapus": (row.get("auto_hapus") or "n").lower(),
                    "retensi_bulan": int(row.get("retensi_bulan") or 12),
                    "schema_locked": (row.get("schema_locked") or "n").lower(),
                    "locked_columns_json": row.get("locked_columns_json")
                }
                for row in rows
            ]
            document = {
                "format": "upload-data-harian.master-nama-file",
                "version": 1,
                "exported_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "settings": settings
            }
            with open(path, "w", encoding="utf-8", newline="") as output:
                json.dump(document, output, ensure_ascii=False, indent=2)
                output.write("\n")
            messagebox.showinfo("Export Berhasil", f"{len(settings)} aturan berhasil diexport ke:\n{path}")
        except Exception as e:
            messagebox.showerror("Export Gagal", f"Gagal mengekspor pengaturan: {e}")
        finally:
            self._safe_close(conn)

    def _validate_master_file_settings_import(self, document):
        if not isinstance(document, dict):
            raise ValueError("Format file pengaturan tidak valid.")
        version = document.get("version")
        if (
            document.get("format") != "upload-data-harian.master-nama-file"
            or isinstance(version, bool)
            or version != 1
        ):
            raise ValueError("Format atau versi file pengaturan tidak didukung.")

        settings = document.get("settings")
        if not isinstance(settings, list):
            raise ValueError("Daftar `settings` tidak valid.")

        normalized = []
        seen_prefixes = set()
        identifier_re = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,59}$")
        sql_type_re = re.compile(
            r"^(?:CHAR|VARCHAR|TINYINT|SMALLINT|MEDIUMINT|INT|BIGINT|DECIMAL|DATE|DATETIME|TIMESTAMP|TIME|DOUBLE|FLOAT|TEXT|MEDIUMTEXT|LONGTEXT)"
            r"(?:\(\d+(?:\s*,\s*\d+)?\))?(?: UNSIGNED)?$",
            re.IGNORECASE
        )

        for index, item in enumerate(settings, 1):
            if not isinstance(item, dict):
                raise ValueError(f"Aturan nomor {index} bukan objek JSON.")

            nama_file = item.get("nama_file")
            nama_table = item.get("nama_table")
            if not isinstance(nama_file, str) or not nama_file.strip() or len(nama_file.strip()) > 100:
                raise ValueError(f"Prefix aturan nomor {index} kosong atau melebihi 100 karakter.")
            if not isinstance(nama_table, str) or not nama_table.strip() or len(nama_table.strip()) > 100:
                raise ValueError(f"Nama tabel aturan nomor {index} kosong atau melebihi 100 karakter.")

            prefix_key = nama_file.strip().casefold()
            if prefix_key in seen_prefixes:
                raise ValueError(f"Prefix `{nama_file.strip()}` muncul lebih dari sekali di file.")
            seen_prefixes.add(prefix_key)

            flags = {}
            for key, default in (("uplod", "y"), ("auto_hapus", "n"), ("schema_locked", "n")):
                value = item.get(key, default)
                if not isinstance(value, str) or value.strip().lower() not in ("y", "n"):
                    raise ValueError(f"Nilai `{key}` pada aturan `{nama_file.strip()}` harus y atau n.")
                flags[key] = value.strip().lower()

            retention = item.get("retensi_bulan", 12)
            if (
                isinstance(retention, bool)
                or not isinstance(retention, int)
                or retention < 1
                or retention > 2147483647
            ):
                raise ValueError(f"Retensi aturan `{nama_file.strip()}` harus angka bulat antara 1 dan 2.147.483.647.")

            locked_json = item.get("locked_columns_json")
            if locked_json is not None:
                if not isinstance(locked_json, str):
                    raise ValueError(f"Skema terkunci aturan `{nama_file.strip()}` tidak valid.")
                try:
                    locked_defs = json.loads(locked_json)
                except (TypeError, ValueError) as err:
                    raise ValueError(f"JSON skema terkunci aturan `{nama_file.strip()}` rusak: {err}")
                if not isinstance(locked_defs, list):
                    raise ValueError(f"Daftar kolom terkunci aturan `{nama_file.strip()}` tidak valid.")
                seen_columns = set()
                for definition in locked_defs:
                    if (
                        not isinstance(definition, list)
                        or len(definition) != 2
                        or not isinstance(definition[0], str)
                        or not identifier_re.fullmatch(definition[0])
                        or not isinstance(definition[1], str)
                        or not sql_type_re.fullmatch(definition[1].strip())
                    ):
                        raise ValueError(f"Definisi kolom terkunci aturan `{nama_file.strip()}` tidak valid.")
                    column_key = definition[0].lower()
                    if column_key in seen_columns:
                        raise ValueError(f"Kolom `{definition[0]}` berulang pada skema aturan `{nama_file.strip()}`.")
                    seen_columns.add(column_key)
                locked_json = json.dumps(locked_defs, ensure_ascii=False)

            normalized.append({
                "nama_file": nama_file.strip(),
                "nama_table": nama_table.strip(),
                "uplod": flags["uplod"],
                "auto_hapus": flags["auto_hapus"],
                "retensi_bulan": retention,
                "schema_locked": flags["schema_locked"],
                "locked_columns_json": locked_json
            })
        return normalized

    def import_master_file_settings(self):
        path = filedialog.askopenfilename(
            title="Import Pengaturan Master Nama File",
            filetypes=[("JSON", "*.json"), ("Semua file", "*.*")]
        )
        if not path:
            return

        conn = None
        try:
            with open(path, "r", encoding="utf-8-sig") as input_file:
                document = json.load(input_file)
            settings = self._validate_master_file_settings_import(document)
            if not settings:
                messagebox.showinfo("Import Pengaturan", "File tidak berisi aturan untuk diimport.")
                return

            if not messagebox.askyesno(
                "Konfirmasi Import",
                f"{len(settings)} aturan akan diimport.\n"
                "Aturan dengan prefix yang sama akan diperbarui; aturan lain tidak dihapus.\n"
                "Lanjutkan?"
            ):
                return

            conn = self.get_control_conn()
            with conn.cursor() as cur:
                self._ensure_master_file_schema_cols(cur)
            conn.commit()
            conn.autocommit(False)
            with conn.cursor() as cur:
                cur.execute("SELECT id, nama_file FROM master_nama_file ORDER BY id ASC")
                existing = {}
                for row in cur.fetchall():
                    existing_name = str(row.get("nama_file") or "").strip()
                    key = existing_name.casefold()
                    if key in existing:
                        raise ValueError(f"Prefix duplikat `{existing_name}` sudah ada di database.")
                    existing[key] = row["id"]

                inserted = 0
                updated = 0
                for item in settings:
                    row_id = existing.get(item["nama_file"].casefold())
                    if row_id is None:
                        cur.execute(
                            """INSERT INTO master_nama_file
                               (nama_file, nama_table, uplod, auto_hapus, retensi_bulan, schema_locked, locked_columns_json)
                               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                            (
                                item["nama_file"], item["nama_table"], item["uplod"],
                                item["auto_hapus"], item["retensi_bulan"], item["schema_locked"],
                                item["locked_columns_json"]
                            )
                        )
                        inserted += 1
                    else:
                        cur.execute(
                            """UPDATE master_nama_file
                               SET nama_table=%s, uplod=%s, auto_hapus=%s, retensi_bulan=%s,
                                   schema_locked=%s, locked_columns_json=%s
                               WHERE id=%s""",
                            (
                                item["nama_table"], item["uplod"], item["auto_hapus"],
                                item["retensi_bulan"], item["schema_locked"], item["locked_columns_json"],
                                row_id
                            )
                        )
                        updated += 1
            conn.commit()
            self.load_master_files()
            self.refresh_per_table_monitor_async()
            messagebox.showinfo(
                "Import Berhasil",
                f"Pengaturan berhasil diimport.\nDitambahkan: {inserted}\nDiperbarui: {updated}"
            )
        except Exception as e:
            if conn:
                self._safe_rollback(conn)
            messagebox.showerror("Import Gagal", f"Gagal mengimport pengaturan: {e}")
        finally:
            self._safe_close(conn)

    def delete_master_file(self):
        sel = self.tree_files.selection()
        if not sel:
            return
        if not messagebox.askyesno("Konfirmasi", "Hapus aturan file terpilih?"):
            return
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                for item in sel:
                    row_id = self.tree_files.item(item, "values")[0]
                    cur.execute("DELETE FROM master_nama_file WHERE id=%s", (int(row_id),))
            self._safe_close(conn)
            self.clear_master_file_form()
            self.load_master_files()
            self.refresh_per_table_monitor_async()
        except Exception as e:
            messagebox.showerror("Error", f"Gagal menghapus aturan file: {e}")

    def run_retention_cleanup_async(self, silent=False):
        threading.Thread(target=self._worker_retention_cleanup, args=(silent,), daemon=True).start()

    def _worker_retention_cleanup(self, silent=False):
        ctrl_conn = None
        target_conn = None
        try:
            ctrl_conn = self.get_control_conn()
            with ctrl_conn.cursor() as cur:
                rules = [r for r in self._fetch_master_file_rows(cur) if (r.get("auto_hapus") or "n").lower() == "y"]
                cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                sql_cfg = cur.fetchone()
            self._safe_close(ctrl_conn)
            ctrl_conn = None

            if not rules:
                if not silent:
                    self.after(0, lambda: messagebox.showinfo("Auto Hapus", "Tidak ada aturan file dengan Auto Hapus = 'y'."))
                return
            if not sql_cfg:
                raise RuntimeError("Konfigurasi DB Data Harian (master_sql) belum diatur.")

            target_db = sanitize_identifier(sql_cfg["database_name"], "db_retail_data")
            target_conn = self._open_target_conn(sql_cfg, target_db=target_db)

            with target_conn.cursor() as tcur:
                tcur.execute("SHOW TABLES")
                all_tables = [list(row.values())[0] for row in tcur.fetchall()]

            today = date.today()
            dropped_tables = 0
            deleted_rows_total = 0

            for rule in rules:
                ret_bln = max(1, int(rule.get("retensi_bulan") or 12))
                total_months = today.year * 12 + (today.month - 1) - ret_bln
                cut_year, cut_month = divmod(total_months, 12)
                cut_month += 1
                cut_day = min(today.day, calendar.monthrange(cut_year, cut_month)[1])
                cutoff_date = date(cut_year, cut_month, cut_day)

                raw_pat = rule["nama_table"].strip().lower()
                has_period_token = any(tok in raw_pat for tok in ("thnblntgl", "tglblnthn", "thnbln", "blnthn"))

                if has_period_token:
                    rx_str = re.escape(raw_pat)
                    rx_str = rx_str.replace("thnblntgl", r"(?P<ymd>\d{6})")
                    rx_str = rx_str.replace("tglblnthn", r"(?P<dmy>\d{6})")
                    rx_str = rx_str.replace("thnbln", r"(?P<ym>\d{4})")
                    rx_str = rx_str.replace("blnthn", r"(?P<my>\d{4})")
                    rx = re.compile(f"^{rx_str}$", re.IGNORECASE)

                    for tbl in all_tables:
                        m = rx.match(tbl)
                        if not m:
                            continue
                        gd = m.groupdict()
                        tbl_date = None
                        try:
                            if gd.get("ymd"):
                                tbl_date = datetime.strptime(gd["ymd"], "%y%m%d").date()
                            elif gd.get("dmy"):
                                tbl_date = datetime.strptime(gd["dmy"], "%d%m%y").date()
                            elif gd.get("ym"):
                                tbl_date = datetime.strptime(gd["ym"] + "01", "%y%m%d").date()
                            elif gd.get("my"):
                                tbl_date = datetime.strptime("01" + gd["my"], "%d%m%y").date()
                        except ValueError:
                            continue

                        if tbl_date and tbl_date < cutoff_date:
                            with target_conn.cursor() as tcur:
                                tcur.execute(f"DROP TABLE IF EXISTS `{tbl}`")
                            target_conn.commit()
                            dropped_tables += 1
                            self.log_console(f"[AUTO HAPUS] DROP TABLE `{tbl}` (lebih lama dari {cutoff_date}).")
                else:
                    safe_tbl = sanitize_identifier(raw_pat)
                    if safe_tbl.lower() not in {t.lower() for t in all_tables}:
                        continue
                    with target_conn.cursor() as tcur:
                        tcur.execute(f"SHOW COLUMNS FROM `{safe_tbl}`")
                        date_col = None
                        for cr in tcur.fetchall():
                            if is_date_column_name(cr["Field"]) and cr["Type"].upper().startswith(("DATE", "DATETIME", "TIMESTAMP")):
                                date_col = cr["Field"]
                                break
                        if date_col:
                            tcur.execute(f"DELETE FROM `{safe_tbl}` WHERE `{date_col}` < %s", (cutoff_date.strftime("%Y-%m-%d"),))
                            affected = tcur.rowcount or 0
                            target_conn.commit()
                            if affected > 0:
                                deleted_rows_total += affected
                                self.log_console(f"[AUTO HAPUS] `{safe_tbl}`: {affected:,} baris (< {cutoff_date}) dihapus.")

            self._safe_close(target_conn)
            target_conn = None
            self.refresh_per_table_monitor_async()

            summary_msg = f"Pembersihan retensi selesai:\n- Tabel lama di-DROP: {dropped_tables}\n- Baris lama dihapus: {deleted_rows_total:,}"
            self.log_console(f"[AUTO HAPUS] Selesai ({dropped_tables} tabel di-drop, {deleted_rows_total:,} baris dihapus).")
            if not silent:
                self.after(0, lambda: messagebox.showinfo("Auto Hapus Selesai", summary_msg))
        except Exception as e:
            self.log_console(f"[ERROR] Gagal menjalankan Auto Hapus: {e}")
            if not silent:
                self.after(0, lambda err=str(e): messagebox.showerror("Error Auto Hapus", err))
        finally:
            self._safe_close(ctrl_conn)
            self._safe_close(target_conn)
    
    def save_and_init_control_db(self):
        self.control_cfg = {
            "host": self.ent_ctrl_host.get().strip(),
            "port": int(self.ent_ctrl_port.get().strip() or 3306),
            "user": self.ent_ctrl_user.get().strip(),
            "pass": self.ent_ctrl_pass.get(),
            "database": self.ent_ctrl_db.get().strip()
        }
        save_control_config(self.control_cfg)
        self.lbl_conn_badge.configure(text="DB Kontrol: Menghubungkan...")
        self.initial_load_async(run_ddl=True)
        messagebox.showinfo("Info", "Konfigurasi DB Kontrol disimpan. Menghubungkan di latar belakang...")

    def save_master_sql(self):
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM master_sql ORDER BY id ASC LIMIT 1")
                row = cur.fetchone()
                params = (
                    self.ent_sql_host.get().strip(),
                    int(self.ent_sql_port.get().strip() or 3306),
                    self.ent_sql_user.get().strip(),
                    self.ent_sql_pass.get(),
                    self.ent_sql_db.get().strip()
                )
                if row:
                    cur.execute("UPDATE master_sql SET host=%s, port=%s, user=%s, pass=%s, database_name=%s, is_active='y' WHERE id=%s", (*params, row["id"]))
                else:
                    cur.execute("INSERT INTO master_sql (host, port, user, pass, database_name, is_active) VALUES (%s, %s, %s, %s, %s, 'y')", params)
            self._safe_close(conn)
            self.lbl_target_db_badge.configure(
                text=f"DB Data Harian: {params[0]} ({params[4]})",
                bg=FLUENT["brand_tint"], fg=FLUENT["brand_fg"], highlightbackground="#C2DDF8"
            )
            self.refresh_store_dropdown_async()
            self.refresh_per_table_monitor_async()
            messagebox.showinfo("Sukses", "Konfigurasi DB Data Harian (master_sql) berhasil disimpan.")
        except Exception as e:
            messagebox.showerror("Error", f"Gagal menyimpan master_sql: {e}")

    def load_upload_logs_async(self):
        raw_kw = self.ent_log_search.get().strip()
        status_filter = self.cmb_log_status.get().strip()
        threading.Thread(target=self._worker_load_upload_logs, args=(raw_kw, status_filter), daemon=True).start()

    def _worker_load_upload_logs(self, raw_kw, status_filter):
        try:
            kw_upper = raw_kw.upper()
            if kw_upper in ("GAGAL", "ERROR", "FAILED"):
                kw = "%ERROR%"
            elif kw_upper in ("SUKSES", "BERHASIL"):
                kw = "%SUCCESS%"
            else:
                kw = f"%{raw_kw}%"

            conn = self.get_control_conn()
            with conn.cursor() as cur:
                if not raw_kw and status_filter == "Semua Status":
                    cur.execute("""
                        SELECT id, uploaded_at, COALESCE(sumber_ftp, '-') AS sumber_ftp, nama_file_zip, kode_toko, tgl_data,
                               nama_file_dalam, nama_table, jumlah_baris, file_size, status, COALESCE(keterangan, '') AS keterangan
                        FROM log_upload
                        ORDER BY id DESC LIMIT 500
                    """)
                else:
                    sql_q = """
                        SELECT id, uploaded_at, COALESCE(sumber_ftp, '-') AS sumber_ftp, nama_file_zip, kode_toko, tgl_data,
                               nama_file_dalam, nama_table, jumlah_baris, file_size, status, COALESCE(keterangan, '') AS keterangan
                        FROM log_upload
                        WHERE 1=1
                    """
                    params = []
                    if status_filter == "SUCCESS":
                        sql_q += " AND status = 'SUCCESS'"
                    elif status_filter in ("ERROR", "FAILED"):
                        sql_q += " AND status IN ('ERROR', 'FAILED')"
                    if raw_kw:
                        sql_q += """
                            AND (
                                nama_file_zip LIKE %s
                                OR kode_toko LIKE %s
                                OR nama_file_dalam LIKE %s
                                OR nama_table LIKE %s
                                OR COALESCE(sumber_ftp, '') LIKE %s
                                OR status LIKE %s
                                OR COALESCE(keterangan, '') LIKE %s
                            )
                        """
                        params.extend([kw, kw, kw, kw, kw, kw, kw])
                    sql_q += " ORDER BY id DESC LIMIT 500"
                    cur.execute(sql_q, params)
                rows = cur.fetchall()
            self._safe_close(conn)

            def _render_logs():
                for item in self.tree_logs.get_children():
                    self.tree_logs.delete(item)
                for r in rows:
                    st = (r["status"] or "SUCCESS").upper()
                    tag = "FAILED" if st in ("FAILED", "ERROR") else "SUCCESS"
                    self.tree_logs.insert("", "end", values=(
                        r["id"], str(r["uploaded_at"]), r["sumber_ftp"], r["nama_file_zip"], r["kode_toko"],
                        str(r["tgl_data"]), r["nama_file_dalam"], r["nama_table"], r["jumlah_baris"],
                        format_bytes(r["file_size"]), st, r["keterangan"]
                    ), tags=(tag,))

            self.after(0, _render_logs)
        except Exception as e:
            self.log_console(f"[WARN] Gagal memuat riwayat log: {e}")

    def delete_selected_logs(self):
        sel = self.tree_logs.selection()
        if not sel:
            messagebox.showinfo("Info", "Pilih baris log yang ingin di-reset terlebih dahulu.")
            return
        if not messagebox.askyesno("Konfirmasi", f"Hapus {len(sel)} log terpilih agar file tersebut dapat di-upload ulang?"):
            return
        try:
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                for item in sel:
                    log_id = self.tree_logs.item(item, "values")[0]
                    cur.execute("DELETE FROM log_upload WHERE id=%s", (int(log_id),))
            self._safe_close(conn)
            self.load_upload_logs_async()
            self.refresh_per_table_monitor_async()
        except Exception as e:
            messagebox.showerror("Error", f"Gagal menghapus log: {e}")

    # =========================================================================
    # THREAD-SAFE UI LOGGING & HELPERS
    # =========================================================================
    def set_status(self, text, force=False):
        now = time.monotonic()
        if not force and (now - self._last_ui_refresh_ts) < 0.08:
            return
        self._last_ui_refresh_ts = now
        self.after(0, lambda: self.lbl_status.configure(text=text))

    def inc_stat(self, key, delta=1):
        def _upd():
            cur_val = int(self.stat_vars[key].get())
            self.stat_vars[key].set(str(cur_val + delta))
        self.after(0, _upd)

    # =========================================================================
    # TEST CONNECTIONS & SCHEMA / INDEX ENGINE
    # =========================================================================
    def test_connections_async(self):
        threading.Thread(target=self._run_test_connections, daemon=True).start()

    def _run_test_connections(self):
        try:
            self.log_console("Menguji koneksi DB Kontrol...")
            conn = self.get_control_conn()
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM master_ftp WHERE LOWER(is_active)='y' ORDER BY id ASC")
                src_list = cur.fetchall()
                cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' LIMIT 1")
                sql_cfg = cur.fetchone()
            self._safe_close(conn)

            if not src_list or not sql_cfg:
                self.log_console("[ERROR] Data sumber aktif (master_ftp) atau DB Data Harian (master_sql) belum lengkap.")
                return

            src_ok_count = 0
            for scfg in src_list:
                tipe = (scfg.get("tipe_sumber") or "FTP").upper()
                label = f"[{tipe}] {scfg.get('nama_koneksi') or 'Sumber'} ({scfg['direktori'] if tipe == 'LOKAL' else scfg['host']})"
                self.log_console(f"Menguji {label}...")
                try:
                    if tipe == "LOKAL":
                        if not os.path.isdir(scfg["direktori"]):
                            raise FileNotFoundError(f"Folder tidak ditemukan: {scfg['direktori']}")
                        items = os.listdir(scfg["direktori"])
                        src_ok_count += 1
                        self.log_console(f"[OK] {label} siap! ({len(items)} item)")
                    else:
                        ftp = FTP()
                        ftp.connect(scfg["host"], int(scfg["port"]), timeout=15)
                        ftp.login(scfg["user"], scfg["pass"])
                        ftp.cwd(scfg["direktori"])
                        files = ftp.nlst()
                        self._safe_close(ftp)
                        src_ok_count += 1
                        self.log_console(f"[OK] {label} terhubung! ({len(files)} item)")
                except Exception as fe:
                    self.log_console(f"[ERROR] {label} gagal: {fe}")

            self.log_console(f"Menguji koneksi DB Data Harian {sql_cfg['host']}:{sql_cfg['port']}...")
            t_conn = _pymysql_connect_compat(
                host=sql_cfg["host"],
                port=int(sql_cfg["port"]),
                user=sql_cfg["user"],
                password=sql_cfg["pass"],
                charset="utf8mb4",
                autocommit=True,
                connect_timeout=5
            )
            with t_conn.cursor() as cur:
                target_db = sanitize_identifier(sql_cfg["database_name"], "db_retail_data")
                db_cs_clause, _ = _get_ddl_charset_clauses(t_conn)
                cur.execute(f"CREATE DATABASE IF NOT EXISTS `{target_db}` {db_cs_clause}")
            self._safe_close(t_conn)
            self.log_console(f"[OK] DB Data Harian terhubung! Database `{sql_cfg['database_name']}` siap.")
            self.after(0, lambda: messagebox.showinfo(
                "Hasil Test Koneksi",
                f"DB Kontrol & DB Data Harian: OK\nSumber Data Aktif Berhasil: {src_ok_count} dari {len(src_list)}"
            ))
        except Exception as e:
            self.log_console(f"[ERROR] Test koneksi gagal: {e}")
            self.after(0, lambda: messagebox.showerror("Test Koneksi Gagal", str(e)))

    def stop_upload(self):
        self.stop_requested = True
        self._retrigger_after_current = False
        if self.var_auto_watch.get():
            self.var_auto_watch.set(False)
            self._stop_realtime_watchers()
            self.lbl_auto_countdown.configure(
                text="Realtime: Dihentikan",
                bg=FLUENT["danger_tint"], fg=FLUENT["danger_fg"], highlightbackground="#F1BBBC"
            )
        self.set_status("Menghentikan proses segera...", force=True)
        self.log_console("[STOP] Permintaan STOP diterima. Proses & Realtime Watch dijeda.")

    def _classify_join_keys(self, file_cols):
        primary_keys = []
        secondary_keys = []

        for col in file_cols:
            cl = col.lower()
            if cl in PRIMARY_JOIN_KEY_NAMES or cl.startswith(("plu_", "prdcd_", "docno_", "no_bukti_", "no_trans_")):
                primary_keys.append(col)
            elif (
                cl in SECONDARY_JOIN_KEY_NAMES
                or cl.startswith(("id_", "kd_", "kode_", "no_", "tgl_", "nik_"))
                or cl.endswith(("_id", "_code", "_kode", "_no"))
            ):
                secondary_keys.append(col)

        return primary_keys[:4], secondary_keys[:6]

    def _ensure_store_date_index(self, target_conn, safe_tbl, store_col_name, date_col_name=None):
        if not store_col_name:
            return
        try:
            with target_conn.cursor() as cur:
                cur.execute(f"SHOW COLUMNS FROM `{safe_tbl}`")
                col_rows = cur.fetchall()
                actual_store_col = None
                detected_date_col = None
                date_cands = {"TANGGAL", "TGL", "DATE", "DOCDATE", "TRANDATE", "TGL_DATA", "TGL_TRAN", "TGL_MUTASI"}

                for cr in col_rows:
                    cname = cr["Field"]
                    cup = cname.upper()
                    ctype = cr["Type"].upper()
                    if cup == store_col_name.upper():
                        actual_store_col = cname
                    if date_col_name and cup == date_col_name.upper():
                        detected_date_col = cname
                    elif not detected_date_col and cup in date_cands and ctype.startswith(("DATE", "DATETIME", "TIMESTAMP")):
                        detected_date_col = cname

                if not actual_store_col:
                    return

                cur.execute(f"SHOW INDEX FROM `{safe_tbl}`")
                idx_rows = cur.fetchall()

                idx_cols = {}
                for r in idx_rows:
                    kname = r.get("Key_name")
                    seq = int(r.get("Seq_in_index") or 0)
                    cname = (r.get("Column_name") or "").lower()
                    idx_cols.setdefault(kname, {})[seq] = cname

                sc_low = actual_store_col.lower()
                dc_low = detected_date_col.lower() if detected_date_col else None

                if dc_low:
                    has_composite = any(
                        cols.get(1) == sc_low and cols.get(2) == dc_low
                        for cols in idx_cols.values()
                    )
                    if not has_composite:
                        cur.execute(
                            f"ALTER TABLE `{safe_tbl}` ADD INDEX `idx_store_date` (`{actual_store_col}`, `{detected_date_col}`)"
                        )
                else:
                    has_store_idx = any(cols.get(1) == sc_low for cols in idx_cols.values())
                    if not has_store_idx:
                        cur.execute(
                            f"ALTER TABLE `{safe_tbl}` ADD INDEX `idx_store` (`{actual_store_col}`)"
                        )
        except Exception as idx_err:
            if "1061" not in str(idx_err):
                self.log_console(f"[INFO] Skip index `{safe_tbl}`: {idx_err}")

    def _ensure_special_date_text_columns(self, cur, table_name):
        cur.execute(f"SHOW COLUMNS FROM `{table_name}`")
        for row in cur.fetchall():
            column_name = row["Field"]
            if not _is_ddmmyyyy_text_date_column(table_name, column_name):
                continue
            if row["Type"].upper() == "VARCHAR(10)":
                continue

            if row["Type"].upper().startswith(("DATE", "DATETIME", "TIMESTAMP")):
                cur.execute(
                    f"ALTER TABLE `{table_name}` MODIFY COLUMN `{column_name}` VARCHAR(20) NULL"
                )
            cur.execute(
                f"UPDATE `{table_name}` "
                f"SET `{column_name}` = DATE_FORMAT(STR_TO_DATE(LEFT(`{column_name}`, 10), '%Y-%m-%d'), '%d-%m-%Y') "
                f"WHERE `{column_name}` REGEXP '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}' "
                f"AND STR_TO_DATE(LEFT(`{column_name}`, 10), '%Y-%m-%d') IS NOT NULL"
            )
            cur.execute(
                f"SELECT COUNT(*) AS too_long FROM `{table_name}` "
                f"WHERE `{column_name}` IS NOT NULL AND CHAR_LENGTH(`{column_name}`) > 10"
            )
            if cur.fetchone()["too_long"]:
                raise ValueError(
                    f"Kolom `{table_name}`.`{column_name}` berisi nilai lebih dari 10 karakter; "
                    "tidak diubah agar data tidak terpotong."
                )
            cur.execute(
                f"ALTER TABLE `{table_name}` MODIFY COLUMN `{column_name}` VARCHAR(10) NULL"
            )

    def _sync_target_table_schema(self, target_conn, table_name, cols, inferred_info, store_col_name, recreate_table=False):
        safe_table = sanitize_identifier(table_name)
        with target_conn.cursor() as cur:
            if recreate_table:
                cur.execute(f"DROP TABLE IF EXISTS `{safe_table}`")
                self.log_console(f"[RECREATE] Tabel `{safe_table}` di-DROP untuk dibuat ulang.")

            cur.execute("SHOW TABLES LIKE %s", (safe_table,))
            exists = cur.fetchone() is not None

            if not exists:
                col_defs = []
                for c in cols:
                    fixed_t = _fixed_column_type_for_table(safe_table, c)
                    inf_t, _ = inferred_info.get(c, ("VARCHAR(30)", True))  # <-- WAJIB ADA
                    if fixed_t == "DATE" and inf_t == "DATETIME":
                        sql_type = "DATETIME"
                    elif fixed_t:
                        sql_type = fixed_t
                    else:
                        sql_type = inf_t
                        if sql_type in ("VARCHAR(4)", "VARCHAR(12)"):
                            sql_type = "VARCHAR(15)"
                        elif sql_type == "INT UNSIGNED":
                            sql_type = "INT"
                        elif sql_type == "BIGINT UNSIGNED":
                            sql_type = "BIGINT"
                    col_defs.append(_build_column_definition(c, sql_type))
                _, tbl_cs_clause = _get_ddl_charset_clauses(target_conn)
                ddl = (
                    f"CREATE TABLE `{safe_table}` ({', '.join(col_defs)}) "
                    f"ENGINE=InnoDB {tbl_cs_clause}"
                )
                cur.execute(ddl)
                self.log_console(f"[CREATE TABLE] `{safe_table}` dibuat ({len(cols)} kolom).")
            else:
                cur.execute(f"SHOW COLUMNS FROM `{safe_table}`")
                existing_map = {r["Field"].lower(): (r["Field"], r["Type"].upper()) for r in cur.fetchall()}
                alter_clauses = []
                alter_logs = []

                for c in cols:
                    nw_type, is_empty = inferred_info.get(c, ("VARCHAR(30)", True))
                    cl = c.lower()
                    if cl not in existing_map:
                        fixed_t = _fixed_column_type_for_table(safe_table, c)
                        if fixed_t == "DATE" and nw_type == "DATETIME":  # <-- PAKAI nw_type, BUKAN inf_t
                            nw_type = "DATETIME"
                        elif fixed_t:
                            nw_type = fixed_t
                        else:
                            if nw_type in ("VARCHAR(4)", "VARCHAR(12)"):
                                nw_type = "VARCHAR(15)"
                            elif nw_type == "INT UNSIGNED":
                                nw_type = "INT"
                            elif nw_type == "BIGINT UNSIGNED":
                                nw_type = "BIGINT"
                        alter_clauses.append(f"ADD COLUMN {_build_column_definition(c, nw_type)}")
                        alter_logs.append(f"+ `{c}` {nw_type}")
                        existing_map[cl] = (c, nw_type.upper())
                    else:
                        actual_col, ex_type = existing_map[cl]
                        wider_type = resolve_wider_sql_type(ex_type, nw_type, is_new_empty=is_empty)
                        if wider_type:
                            alter_clauses.append(f"MODIFY COLUMN `{actual_col}` {wider_type} NULL")
                            alter_logs.append(f"`{actual_col}`: {ex_type} -> {wider_type}")
                            existing_map[cl] = (actual_col, wider_type.upper())

                if alter_clauses:
                    cur.execute(f"ALTER TABLE `{safe_table}` {', '.join(alter_clauses)}")
                    self.log_console(f"[ALTER TABLE] `{safe_table}`: {', '.join(alter_logs)}")

            self._ensure_special_date_text_columns(cur, safe_table)
            cur.execute(f"SHOW COLUMNS FROM `{safe_table}`")
            column_rows = cur.fetchall()
            active_col_types = {r["Field"]: r["Type"].upper() for r in column_rows}
            insert_defaults = _non_null_column_defaults(column_rows)
            all_existing_cols = list(active_col_types.keys())
            actual_map = {k.lower(): k for k in active_col_types.keys()}

            actual_store_col = actual_map.get((store_col_name or "").lower(), store_col_name)
            date_col_name = None
            preferred_date_names = tuple(c.lower() for c in DATE_COL_CANDIDATES) + ("tgl_trx", "tgl_data", "tgl_so")
            for cand in preferred_date_names:
                if cand in actual_map and (
                    active_col_types[actual_map[cand]].startswith(("DATE", "DATETIME", "TIMESTAMP"))
                    or _is_ddmmyyyy_text_date_column(safe_table, actual_map[cand])
                    or _is_monthly_text_date_column(
                        safe_table, actual_map[cand], active_col_types[actual_map[cand]]
                    )
                ):
                    date_col_name = actual_map[cand]
                    break
            if not date_col_name:
                for col_name, col_type in active_col_types.items():
                    if (
                        col_type.startswith(("DATE", "DATETIME", "TIMESTAMP"))
                        and is_date_column_name(col_name)
                    ) or _is_monthly_text_date_column(safe_table, col_name, col_type):
                        date_col_name = col_name
                        break

            self._ensure_join_indexes(cur, safe_table, all_existing_cols, active_col_types, actual_store_col, date_col_name)
            return safe_table, active_col_types, date_col_name, insert_defaults


    def _record_failed_log(self, ctrl_conn, src_label, zip_name, inner_name, meta, table_name, arc_size, file_size, inner_crc, file_mtime, err_msg):
        try:
            ctrl_conn = self._ensure_conn_alive(ctrl_conn, self.get_control_conn)
            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            err_clean = str(err_msg)[:500]
            with ctrl_conn.cursor() as ccur:
                ccur.execute("""
                    INSERT INTO log_upload
                    (sumber_ftp, nama_file_zip, nama_file_dalam, kode_toko, tgl_data, nama_table, jumlah_baris, archive_size, file_size, inner_crc, file_mtime, status, keterangan, uploaded_at)
                    VALUES (%s, %s, %s, %s, %s, %s, 0, %s, %s, %s, %s, 'ERROR', %s, %s)
                    ON DUPLICATE KEY UPDATE
                        sumber_ftp=VALUES(sumber_ftp),
                        nama_table=VALUES(nama_table),
                        jumlah_baris=0,
                        archive_size=VALUES(archive_size),
                        file_size=VALUES(file_size),
                        inner_crc=VALUES(inner_crc),
                        file_mtime=VALUES(file_mtime),
                        status='ERROR',
                        keterangan=VALUES(keterangan),
                        uploaded_at=VALUES(uploaded_at)
                """, (
                    src_label,
                    zip_name,
                    inner_name,
                    meta.get("kode_toko", ""),
                    meta.get("tgl_str"),
                    table_name,
                    int(arc_size or 0),
                    int(file_size or 0),
                    int(inner_crc or 0),
                    file_mtime,
                    err_clean,
                    now_str
                ))
        except Exception as log_err:
            self.log_console(f"[WARN] Gagal menyimpan log error ke DB Kontrol: {log_err}")
        return ctrl_conn

    def _ensure_join_indexes(self, cur, safe_table, all_cols, active_col_types, store_col_name, date_col_name, minimal=True):
        cur.execute(f"SHOW INDEX FROM `{safe_table}`")
        index_rows = cur.fetchall()
        existing_indexes = {r["Key_name"].lower() for r in index_rows}
        existing_index_columns = {}
        for row in index_rows:
            index_name = row.get("Key_name")
            column_name = row.get("Column_name")
            if index_name and column_name:
                existing_index_columns.setdefault(index_name.lower(), {})[
                    int(row["Seq_in_index"])
                ] = column_name.lower()

        def _col_index_expr(col_name, max_prefix=60):
            ctype = active_col_types.get(col_name, "VARCHAR(30)").upper()
            if "TEXT" in ctype or "BLOB" in ctype:
                return f"`{col_name}`({min(40, max_prefix)})"
            if ctype.startswith(("CHAR", "VARCHAR")):
                m = re.search(r"\((\d+)\)", ctype)
                vlen = int(m.group(1)) if m else 100
                if vlen > max_prefix:
                    return f"`{col_name}`({max_prefix})"
            return f"`{col_name}`"

        def _create_idx_if_missing(idx_name, cols_expr):
            clean_idx = sanitize_identifier(idx_name)
            if clean_idx.lower() in existing_indexes:
                return False
            try:
                cur.execute(f"CREATE INDEX `{clean_idx}` ON `{safe_table}` ({cols_expr})")
                existing_indexes.add(clean_idx.lower())
                return True
            except Exception as idx_err:
                self.log_console(f"[WARN] Gagal membuat index `{clean_idx}` pada `{safe_table}`: {idx_err}")
                return False

        created_list = []
        has_composite_store_idx = False
        is_daily_tbl = bool(re.search(r"(?<!\d)\d{6}$", safe_table))
        is_monthly_tbl = not is_daily_tbl and bool(re.search(r"(?<!\d)\d{4}$", safe_table))

        if is_daily_tbl or is_monthly_tbl:
            columns_by_lower = {col.lower(): col for col in all_cols}
            actual_store_col = columns_by_lower.get((store_col_name or "").lower())
            if not actual_store_col:
                actual_store_col = next(
                    (columns_by_lower[candidate.lower()] for candidate in STORE_COL_CANDIDATES
                     if candidate.lower() in columns_by_lower),
                    None,
                )

            if actual_store_col:
                product_col = columns_by_lower.get("prdcd") or columns_by_lower.get("plu")
                category_col = columns_by_lower.get("cat_cod") or columns_by_lower.get("catcod")
                desired_cols = [actual_store_col]
                if product_col:
                    desired_cols.append(product_col)
                    if category_col:
                        desired_cols.append(category_col)
                    if is_monthly_tbl and date_col_name:
                        actual_date_col = columns_by_lower.get(date_col_name.lower())
                        if actual_date_col:
                            desired_cols.append(actual_date_col)

                desired_lower = [col.lower() for col in desired_cols]
                has_desired_index = any(
                    [
                        column_name
                        for _, column_name in sorted(index_columns.items())
                    ][:len(desired_lower)] == desired_lower
                    for index_columns in existing_index_columns.values()
                )
                if not has_desired_index:
                    base_index_name = sanitize_identifier(
                        "idx_" + "_".join(col.lower() for col in desired_cols)
                    )
                    index_name = base_index_name
                    suffix = 2
                    while index_name.lower() in existing_indexes:
                        index_name = f"{base_index_name}_{suffix}"
                        suffix += 1
                    cols_expr = ", ".join(
                        _col_index_expr(col, 40 if col.upper() not in STORE_COL_SET_UPPER else 10)
                        for col in desired_cols
                    )
                    if _create_idx_if_missing(index_name, cols_expr):
                        created_list.append(index_name)

            if created_list:
                self.log_console(f"[INDEX] `{safe_table}`: + {', '.join(created_list)}")
            return

        # 1. Index komposit (Toko, Tanggal) untuk DELETE presisi & filter cepat
        if store_col_name and date_col_name:
            if _create_idx_if_missing(
                f"idx_{store_col_name}_{date_col_name}",
                f"{_col_index_expr(store_col_name, 10)}, {_col_index_expr(date_col_name, 20)}"
            ):
                created_list.append(f"idx_{store_col_name}_{date_col_name}")
            has_composite_store_idx = True
        elif store_col_name:
            if _create_idx_if_missing(f"idx_{store_col_name}", _col_index_expr(store_col_name, 10)):
                created_list.append(f"idx_{store_col_name}")

        # Pada tabel harian (akhiran 6 digit YYMMDD/DDMMYY), tidak perlu index tanggal tunggal
        is_daily_tbl = bool(re.search(r"(?:^|_)\d{6}$|\d{6}$", safe_table))
        if date_col_name and (not minimal or not is_daily_tbl or not store_col_name):
            if _create_idx_if_missing(f"idx_{date_col_name}", _col_index_expr(date_col_name, 20)):
                created_list.append(f"idx_{date_col_name}")

        # 2. Index join utama: saat upload cukup 1 key utama agar hemat RAM & insert cepat di server 4GB
        primary_keys, secondary_keys = self._classify_join_keys(all_cols)
        if minimal:
            for pk in primary_keys[:1]:
                if _create_idx_if_missing(f"idx_{pk}", _col_index_expr(pk, 40)):
                    created_list.append(f"idx_{pk}")
        else:
            for col in all_cols:
                if col.upper() in STORE_COL_SET_UPPER:
                    if store_col_name and col.lower() == store_col_name.lower() and has_composite_store_idx:
                        continue
                    if _create_idx_if_missing(f"idx_{col}", _col_index_expr(col, 10)):
                        created_list.append(f"idx_{col}")

            for pk in primary_keys[:3]:
                if _create_idx_if_missing(f"idx_{pk}", _col_index_expr(pk, 40)):
                    created_list.append(f"idx_{pk}")
                if store_col_name and pk.lower() != store_col_name.lower():
                    if _create_idx_if_missing(
                        f"idx_{store_col_name}_{pk}",
                        f"{_col_index_expr(store_col_name, 10)}, {_col_index_expr(pk, 40)}"
                    ):
                        created_list.append(f"idx_{store_col_name}_{pk}")

            low_card_skip = {"shift", "pos", "station", "div", "dep", "kat", "jam", "waktu", "gudang"}
            useful_sk = [sk for sk in secondary_keys if sk.lower() not in low_card_skip and sk.upper() not in STORE_COL_SET_UPPER][:2]
            for sk in useful_sk:
                if _create_idx_if_missing(f"idx_{sk}", _col_index_expr(sk, 40)):
                    created_list.append(f"idx_{sk}")

        if created_list:
            self.log_console(f"[INDEX] `{safe_table}`: + {', '.join(created_list)}")

    def _filter_harian_rows_by_period(
        self, raw_cols, raw_rows, meta, tgl_dari_str="", tgl_sampai_str="",
        rule_name="", table_name="", inner_name=""
    ):
        """Khusus file harian: saring baris agar hanya tanggal dalam periode yang di-upload."""
        is_harian = any(
            (name or "").strip().lower().startswith("harian")
            for name in (rule_name, table_name, inner_name)
        )
        if not is_harian or not raw_rows:
            return raw_rows, 0

        date_col_idx = None
        for cand in DATE_COL_CANDIDATES:
            for idx, col_name in enumerate(raw_cols):
                if col_name.strip().upper() == cand:
                    date_col_idx = idx
                    break
            if date_col_idx is not None:
                break

        if date_col_idx is None:
            for idx, col_name in enumerate(raw_cols):
                cu = col_name.strip().upper()
                if cu.startswith("TGL") or cu.endswith("_DATE"):
                    date_col_idx = idx
                    break

        if date_col_idx is None:
            return raw_rows, 0

        d_min = None
        d_max = None
        if tgl_dari_str:
            try:
                d_min = datetime.strptime(tgl_dari_str.strip(), "%Y-%m-%d").date()
            except Exception:
                pass
        if tgl_sampai_str:
            try:
                d_max = datetime.strptime(tgl_sampai_str.strip(), "%Y-%m-%d").date()
            except Exception:
                pass

        arch_dt = meta.get("tgl_obj")
        if d_min is None and d_max is None and arch_dt is not None:
            d_min = arch_dt
            d_max = arch_dt
        elif d_min is not None and d_max is None:
            d_max = d_min
        elif d_max is not None and d_min is None:
            d_min = d_max

        if d_min and d_max and d_max < d_min:
            d_min, d_max = d_max, d_min

        d_min_str = d_min.strftime("%Y-%m-%d") if d_min else None
        d_max_str = d_max.strftime("%Y-%m-%d") if d_max else None

        tbl_low = (table_name or "").strip().lower()
        is_monthly_tbl = (
            ("thnbln" in tbl_low and "thnblntgl" not in tbl_low)
            or ("blnthn" in tbl_low and "tglblnthn" not in tbl_low)
        )
        target_yymm = meta.get("yymm", "")

        kept_rows = []
        skipped_count = 0

        for row in raw_rows:
            raw_val = (row[date_col_idx] if date_col_idx < len(row) else "").strip()
            if not raw_val or raw_val.upper() == "NULL":
                skipped_count += 1
                continue

            parsed_str = _parse_date_fast(raw_val)
            if parsed_str is None:
                dt_full = _parse_datetime_fast(raw_val)
                parsed_str = dt_full[:10] if dt_full is not None else None

            if not parsed_str:
                skipped_count += 1
                continue

            if is_monthly_tbl and target_yymm:
                row_yymm = f"{parsed_str[2:4]}{parsed_str[5:7]}"
                if row_yymm != target_yymm:
                    skipped_count += 1
                    continue

            if d_min_str and parsed_str < d_min_str:
                skipped_count += 1
                continue
            if d_max_str and parsed_str > d_max_str:
                skipped_count += 1
                continue

            kept_rows.append(row)

        return kept_rows, skipped_count

    def _prepare_columns_for_store(
        self, raw_file_cols, raw_data_rows, kode_toko, tgl_str="", table_pattern="",
        resolved_table_name="", store_col_default=None, add_date_if_missing=True
    ):
        cols = list(raw_file_cols)
        rows = raw_data_rows

        pat_lower = (table_pattern or "").strip().lower()
        tbl_lower = (resolved_table_name or "").strip().lower()
        table_names = (pat_lower, tbl_lower)
        is_ttd_table = any(
            name == "ttd_thnblntgl" or bool(re.fullmatch(r"ttd_\d{6}", name))
            for name in table_names
        )
        is_harian_monthly_table = any(
            name == "harian_thnbln" or bool(re.fullmatch(r"harian_\d{4}", name))
            for name in table_names
        )
        iso_date_cols = set()
        default_date_col = None
        if is_ttd_table:
            iso_date_cols.add("tanggal")
            default_date_col = "TANGGAL"
        if is_harian_monthly_table:
            iso_date_cols.add("pos_date")
            default_date_col = "POS_DATE"
        if pat_lower.startswith("wt_") or tbl_lower.startswith("wt_"):
            iso_date_cols.update(("tgl1", "tgl2"))

        special_date_col = next(
            (
                col_name
                for col_name in ("tanggal", "sotgl")
                if _is_ddmmyyyy_text_date_column(pat_lower, col_name)
                or _is_ddmmyyyy_text_date_column(tbl_lower, col_name)
            ),
            None,
        )

        # Khusus tabel wt_*: ubah docno -> bukti_no dan div -> divisi
        if pat_lower.startswith("wt_") or tbl_lower.startswith("wt_"):
            cols = [
                (
                    ("BUKTI_NO" if c.isupper() else "bukti_no")
                    if c.strip().lower() == "docno"
                    else ("DIVISI" if c.isupper() else "divisi")
                    if c.strip().lower() == "div"
                    else c
                )
                for c in cols
            ]

        found_store_col = None
        for cand in STORE_COL_CANDIDATES:
            for c in cols:
                if c.upper() == cand:
                    found_store_col = c
                    break
            if found_store_col:
                break

        if not found_store_col:
            if store_col_default:
                target_store_col = store_col_default
            elif pat_lower.startswith("bnl_") or tbl_lower.startswith("bnl_"):
                target_store_col = "KODETOKO"
            elif pat_lower.startswith("st_") or tbl_lower.startswith("st_"):
                target_store_col = "KODE_TOKO"
            elif pat_lower.startswith("custab_") or tbl_lower.startswith("custab_"):
                target_store_col = "SHOP"
            else:
                target_store_col = "TOKO"

            cols.append(target_store_col)
            for r in rows:
                r.append(kode_toko)
            found_store_col = target_store_col

        # Deteksi semua kolom tanggal di file ini (termasuk SOTGL, TGL, TANGGAL, dll.)
        date_col_indices = []
        for cand in DATE_COL_CANDIDATES:
            for idx, c in enumerate(cols):
                if c.upper() == cand and idx not in date_col_indices:
                    date_col_indices.append(idx)
        for idx, c in enumerate(cols):
            if idx not in date_col_indices and is_date_column_name(c):
                date_col_indices.append(idx)

        def _is_valid_date_cell(val):
            if _is_empty_or_zero_date(val):
                return False
            return (_parse_date_fast(val) is not None) or (_parse_datetime_fast(val) is not None)

        if not date_col_indices:
            if tgl_str and add_date_if_missing:
                cols.append(special_date_col or default_date_col or "TANGGAL")
                for r in rows:
                    r.append(tgl_str)
        elif tgl_str and rows:
            any_valid_date = any(
                _is_valid_date_cell(r[d_idx])
                for r in rows
                for d_idx in date_col_indices
                if d_idx < len(r)
            )
            primary_d_idx = date_col_indices[0]
            if not any_valid_date:
                # Semua kolom tanggal kosong (misal SOTGL pada sbd_, sbde_, sbe_, skd_, skde_, ske_)
                for r in rows:
                    if primary_d_idx < len(r):
                        r[primary_d_idx] = tgl_str
            else:
                # Lengkapi baris yang sel tanggal utamanya kosong
                for r in rows:
                    if primary_d_idx < len(r) and not _is_valid_date_cell(r[primary_d_idx]):
                        r[primary_d_idx] = tgl_str

        if special_date_col:
            for idx, col_name in enumerate(cols):
                if col_name.strip().lower() != special_date_col:
                    continue
                for row in rows:
                    if idx >= len(row):
                        continue
                    raw = str(row[idx] or "").strip()
                    if _is_empty_or_zero_date(raw):
                        row[idx] = ""
                        continue
                    parsed = _parse_date_fast(raw)
                    if parsed is None:
                        parsed_dt = _parse_datetime_fast(raw)
                        parsed = parsed_dt[:10] if parsed_dt else None
                    if parsed:
                        row[idx] = datetime.strptime(parsed, "%Y-%m-%d").strftime("%d-%m-%Y")

        if iso_date_cols:
            for idx, col_name in enumerate(cols):
                if col_name.strip().lower() not in iso_date_cols:
                    continue
                for row in rows:
                    if idx >= len(row):
                        continue
                    raw = str(row[idx] or "").strip()
                    if _is_empty_or_zero_date(raw):
                        row[idx] = ""
                        continue
                    parsed = _parse_date_fast(raw)
                    if parsed is None:
                        parsed_dt = _parse_datetime_fast(raw)
                        parsed = parsed_dt[:10] if parsed_dt else None
                    if parsed:
                        row[idx] = parsed

        return cols, rows, found_store_col

    def start_upload(self, is_auto=False, use_pending_only=False):
        if self.is_running:
            return

        if not is_auto and self.cmb_mode.current() == 2 and self.var_recreate_on_force.get():
            ok = messagebox.askyesno(
                "Konfirmasi Recreate Tabel",
                "Opsi 'Recreate Tabel saat Force' aktif.\n"
                "Tabel tujuan yang diproses akan di-DROP dan dibuat ulang dari nol sesuai tipe kolom presisi terbaru.\n\nLanjutkan?"
            )
            if not ok:
                return

        self.is_running = True
        self.stop_requested = False

        if not is_auto:
            for k in self.stat_vars:
                self.stat_vars[k].set("0")
            for item in self.tree_monitor.get_children():
                self.tree_monitor.delete(item)

        self.btn_start.configure(state="disabled")
        self.btn_stop.configure(state="normal")
        threading.Thread(target=self._etl_worker, args=(is_auto, use_pending_only), daemon=True).start()

    def _get_staging_dir(self):
        base_dir = os.path.dirname(os.path.abspath(__file__))
        st_dir = os.path.join(base_dir, STAGING_DIR_NAME)
        os.makedirs(st_dir, exist_ok=True)
        return st_dir

    def _cleanup_staging_files(self, file_paths=None):
        try:
            st_dir = self._get_staging_dir()
            if file_paths:
                for fp in file_paths:
                    for p in (fp, f"{fp}.part"):
                        if p and os.path.isfile(p):
                            try:
                                os.remove(p)
                            except OSError:
                                pass
            # Bersihkan sisa file .part yang tertinggal
            for entry in os.scandir(st_dir):
                if entry.is_file() and entry.name.endswith(".part"):
                    try:
                        os.remove(entry.path)
                    except OSError:
                        pass
        except Exception:
            pass

    def _etl_worker(self, is_auto=False, use_pending_only=False):
        ftp = None
        ctrl_conn = None
        target_conn = None
        staged_files_created = []

        try:
            mode_idx = self.cmb_mode.current()  # 0=Normal, 1=Smart Update, 2=Force
            recreate_on_force = (not is_auto and mode_idx == 2 and self.var_recreate_on_force.get())
            recreated_tables_done = set()
            table_schema_cache = {}  # {tbl_key: (safe_table, active_col_types, date_col_name, insert_defaults)}

            filter_toko = self._get_selected_store_code()
            tgl_dari_str = self.ent_tgl_dari.get().strip()
            tgl_sampai_str = self.ent_tgl_sampai.get().strip()

            tgl_dari = datetime.strptime(tgl_dari_str, "%Y-%m-%d").date() if tgl_dari_str else None
            tgl_sampai = datetime.strptime(tgl_sampai_str, "%Y-%m-%d").date() if tgl_sampai_str else None

            ctrl_conn = self.get_control_conn()
            with ctrl_conn.cursor() as cur:
                cur.execute("SELECT * FROM master_ftp WHERE LOWER(is_active)='y' ORDER BY id ASC")
                sources = cur.fetchall()
                cur.execute("SELECT * FROM master_sql WHERE LOWER(is_active)='y' ORDER BY id ASC LIMIT 1")
                sql_cfg = cur.fetchone()
                cur.execute("SELECT * FROM master_nama_file WHERE LOWER(uplod)='y' ORDER BY id ASC")
                file_rules = cur.fetchall()

            rules_by_id = {r["id"]: r for r in file_rules}

            if not sources or not sql_cfg:
                raise RuntimeError("Konfigurasi sumber aktif (master_ftp) atau DB Data Harian (master_sql) tidak ditemukan.")
            if not file_rules:
                raise RuntimeError("Tidak ada aturan file aktif (uplod='y') pada master_nama_file.")

            # -----------------------------------------------------------------
            # PEMINDAIAN SNAPSHOT & FILTER KANDIDAT ARSIP
            # -----------------------------------------------------------------
            pending_hint = set(self._pending_changed_files)
            self._pending_changed_files.clear()

            raw_candidates = []  # (scfg, src_label, file_name, meta, file_size, file_mtime)
            new_snapshots = {}
            any_source_changed = False

            for scfg in sources:
                if self.stop_requested:
                    break
                sid = scfg["id"]
                tipe = (scfg.get("tipe_sumber") or "FTP").upper()
                src_label = f"[{tipe}] {scfg.get('nama_koneksi') or ('Lokal' if tipe == 'LOKAL' else 'FTP')}"

                try:
                    if tipe == "LOKAL":
                        snap = scan_local_snapshot(scfg["direktori"])
                    else:
                        tmp_ftp = FTP()
                        tmp_ftp.connect(scfg["host"], int(scfg["port"]), timeout=20)
                        tmp_ftp.login(scfg["user"], scfg["pass"])
                        snap = scan_ftp_snapshot(tmp_ftp, scfg["direktori"])
                        self._safe_close(tmp_ftp)

                    new_snapshots[sid] = snap
                    old_snap = self._source_snapshots.get(sid, {})
                    changed_in_src = {fn for fn, sig in snap.items() if old_snap.get(fn) != sig}
                    if changed_in_src or not old_snap:
                        any_source_changed = True

                    for bname, (arc_size, arc_mtime) in snap.items():
                        if is_auto and use_pending_only and old_snap:
                            if bname not in changed_in_src and bname not in pending_hint:
                                continue
                        meta = parse_archive_filename(bname)
                        if not meta and tipe == "LOKAL":
                            meta = parse_file_t_filename(bname)
                        if not meta:
                            continue
                        if meta.get("is_file_t"):
                            arc_mtime = arc_mtime.split(":", 1)[0]
                            if not any(_is_file_t_rule(r.get("nama_file")) for r in file_rules):
                                continue
                        else:
                            if tgl_dari and meta["tgl_obj"] < tgl_dari:
                                continue
                            if tgl_sampai and meta["tgl_obj"] > tgl_sampai:
                                continue
                        if filter_toko and meta["kode_toko"] != filter_toko:
                            continue
                        raw_candidates.append((scfg, src_label, bname, meta, arc_size, arc_mtime))
                except Exception as scan_err:
                    self.log_console(f"[ERROR] Gagal memindai {src_label}: {scan_err}")

            if is_auto and use_pending_only and not any_source_changed and not raw_candidates:
                self._source_snapshots.update(new_snapshots)
                return

            target_db = sanitize_identifier(sql_cfg["database_name"], "db_retail_data")
            init_conn = self._open_target_conn(sql_cfg)
            with init_conn.cursor() as cur:
                db_cs_clause, _ = _get_ddl_charset_clauses(init_conn)
                cur.execute(f"CREATE DATABASE IF NOT EXISTS `{target_db}` {db_cs_clause}")
            init_conn.commit()
            self._safe_close(init_conn)

            target_conn = self._open_target_conn(sql_cfg, target_db=target_db)

            valid_stores_cache = {}
            ignored_other_branch = 0
            candidates = []

            for item in raw_candidates:
                meta = item[3]
                yymm = meta["yymm"]
                if yymm not in valid_stores_cache:
                    smap = self._fetch_valid_stores_for_yymm(target_conn, yymm)
                    if smap is None:
                        valid_stores_cache[yymm] = None
                    else:
                        valid_stores_cache[yymm] = set(smap.keys())
                        self.log_console(f"[MASTER TOKO] Memuat {len(smap)} toko cabang dari `toko{yymm}`.")
                allowed_set = valid_stores_cache[yymm]
                if allowed_set is not None and meta["kode_toko"] not in allowed_set:
                    if meta.get("is_file_t"):
                        self.log_console(
                            f"[FILE T] {item[2]} tetap diproses dengan kode toko dari nama file "
                            "(tidak terdaftar di tokothnbln)."
                        )
                    else:
                        ignored_other_branch += 1
                        continue
                candidates.append(item)

            if ignored_other_branch > 0:
                self.log_console(f"[FILTER CABANG] {ignored_other_branch} arsip diabaikan (tidak terdaftar di `tokothnbln`).")

            def _archive_type_rank(fname):
                up = fname.strip().upper()
                if up.startswith("HR"):
                    return 1
                if up.startswith("FR"):
                    return 2
                if up.startswith("CR"):
                    return 3
                return 9

            candidates.sort(key=lambda x: (x[3]["tgl_obj"], _archive_type_rank(x[2]), x[3]["kode_toko"], x[0]["id"]))
            total_zips = len(candidates)
            total_daily_stores = len({
                (item[3]["tgl_str"], item[3]["kode_toko"])
                for item in candidates
            })

            if total_zips > 0:
                def _reset_auto_kpi():
                    if is_auto:
                        for k in self.stat_vars:
                            self.stat_vars[k].set("0")
                    self.stat_vars["zip_total"].set(str(total_daily_stores))
                    self.progress.configure(maximum=max(total_zips, 1), value=0)
                self.after(0, _reset_auto_kpi)
            else:
                self.after(0, lambda: (
                    self.stat_vars["zip_total"].set("0"),
                    self.progress.configure(maximum=1, value=0)
                ))

            # Cek riwayat log_upload agar file yang identik tidak diunduh ulang (batasi rentang tanggal kandidat)
            ctrl_conn = self._ensure_conn_alive(ctrl_conn, self.get_control_conn)
            bulk_logs_by_zip = {}
            file_t_names = [c[2] for c in candidates if c[3].get("is_file_t")]
            with ctrl_conn.cursor() as cur:
                if tgl_dari and tgl_sampai:
                    log_query = """
                        SELECT nama_file_zip, nama_file_dalam, nama_table, archive_size, file_size, inner_crc, file_mtime, status
                        FROM log_upload WHERE tgl_data BETWEEN %s AND %s
                    """
                    log_params = [tgl_dari.strftime("%Y-%m-%d"), tgl_sampai.strftime("%Y-%m-%d")]
                    if file_t_names:
                        placeholders = ", ".join(["%s"] * len(file_t_names))
                        log_query += f" OR nama_file_zip IN ({placeholders})"
                        log_params.extend(file_t_names)
                    cur.execute(
                        log_query,
                        log_params
                    )
                elif candidates:
                    min_cand_d = min(c[3]["tgl_obj"] for c in candidates).strftime("%Y-%m-%d")
                    max_cand_d = max(c[3]["tgl_obj"] for c in candidates).strftime("%Y-%m-%d")
                    cur.execute(
                        """SELECT nama_file_zip, nama_file_dalam, nama_table, archive_size, file_size, inner_crc, file_mtime, status
                           FROM log_upload WHERE tgl_data BETWEEN %s AND %s""",
                        (min_cand_d, max_cand_d)
                    )
                else:
                    cur.execute(
                        """SELECT nama_file_zip, nama_file_dalam, archive_size, file_size, inner_crc, file_mtime, status
                           FROM log_upload WHERE 1=0"""
                    )
                for lr in cur.fetchall():
                    bulk_logs_by_zip.setdefault(lr["nama_file_zip"], {})[lr["nama_file_dalam"]] = lr

            skip_counter = 0
            smart_metadata_mismatch_count = 0
            to_process = []

            for scfg, src_label, zip_name, meta, src_arc_size, src_mtime in candidates:
                logged_map = bulk_logs_by_zip.get(zip_name, {})
                logged_valid_files = {k: v for k, v in logged_map.items() if k != "(ARSIP ZIP)"}
                file_t_target_changed = False
                if meta.get("is_file_t"):
                    file_t_rules = [r for r in file_rules if _is_file_t_rule(r.get("nama_file"))]
                    if len(file_t_rules) != 1:
                        file_t_target_changed = True
                    else:
                        expected_table = sanitize_identifier(
                            resolve_pattern(file_t_rules[0]["nama_table"], meta)
                        ).lower()
                        file_t_target_changed = any(
                            str(entry.get("nama_table") or "").lower() != expected_table
                            for entry in logged_valid_files.values()
                            if entry.get("status") == "SUCCESS"
                        )

                is_file_t = bool(meta.get("is_file_t"))
                if not is_file_t and mode_idx == 0 and not file_t_target_changed and logged_valid_files and all(v["status"] == "SUCCESS" for v in logged_valid_files.values()):
                    skip_counter += len(logged_valid_files)
                    continue

                if not is_file_t and mode_idx == 1 and not file_t_target_changed and logged_valid_files and all(v["status"] == "SUCCESS" for v in logged_valid_files.values()):
                    sample_log = next(iter(logged_valid_files.values()))
                    logged_arc = int(sample_log.get("archive_size") or 0)
                    same_arc_size = (src_arc_size > 0 and logged_arc == src_arc_size)
                    same_mtime = (src_mtime and sample_log.get("file_mtime") == src_mtime)
                    if same_arc_size and (same_mtime or not src_mtime):
                        skip_counter += len(logged_valid_files)
                        continue
                    smart_metadata_mismatch_count += 1

                to_process.append((scfg, src_label, zip_name, meta, src_arc_size, src_mtime))

            if skip_counter > 0:
                self.after(0, lambda sc=skip_counter: self.stat_vars["file_skip"].set(str(sc)))
            if smart_metadata_mismatch_count > 0:
                self.log_console(
                    f"[SMART UPDATE] {smart_metadata_mismatch_count} arsip memiliki "
                    "ukuran/waktu FTP berbeda atau metadata log belum lengkap; arsip diunduh "
                    "untuk memeriksa CRC isi sebelum memutuskan upload ulang."
                )

            processed_done = total_zips - len(to_process)
            self.after(0, lambda v=processed_done: self.progress.configure(maximum=max(total_zips, 1), value=v))

            # =================================================================
            # PIPELINE PARALEL: DOWNLOAD FTP -> EKSTRAK STREAMING -> UPLOAD SQL
            # =================================================================
            staged_ftp_paths = {}     # {(src_id, zip_name): local_stage_path}
            local_items = [
                item for item in to_process
                if (item[0].get("tipe_sumber") or "FTP").upper() != "FTP"
            ]
            ftp_items_to_dl = [
                item for item in to_process
                if (item[0].get("tipe_sumber") or "FTP").upper() == "FTP"
            ]

            dl_ready_q = queue.Queue()
            DL_SENTINEL = object()

            if ftp_items_to_dl and not self.stop_requested:
                staging_dir = self._get_staging_dir()
                self._cleanup_staging_files()
                total_ftp_dl = len(ftp_items_to_dl)
                self.log_console(f"[PIPELINE FTP] Mengunduh {total_ftp_dl} arsip FTP sambil paralel ekstrak & upload ke SQL...")

                ftp_by_src = {}
                for item in ftp_items_to_dl:
                    ftp_by_src.setdefault(item[0]["id"], []).append(item)

                def _ftp_download_worker():
                    dl_ftp = None
                    try:
                        for sid, items in ftp_by_src.items():
                            if self.stop_requested:
                                break
                            scfg_s = items[0][0]
                            src_lbl_s = items[0][1]
                            try:
                                self._safe_close(dl_ftp)
                                dl_ftp = FTP()
                                dl_ftp.connect(scfg_s["host"], int(scfg_s["port"]), timeout=30)
                                dl_ftp.login(scfg_s["user"], scfg_s["pass"])
                                dl_ftp.cwd(scfg_s["direktori"])
                            except Exception as conn_err:
                                self.log_console(f"[ERROR] Gagal koneksi {src_lbl_s}: {conn_err}")
                                for item_t in items:
                                    dl_ready_q.put(("DL_ERR", item_t, str(conn_err)))
                                continue

                            for item_t in items:
                                if self.stop_requested:
                                    break
                                _, s_lbl, z_name, _, _, _ = item_t
                                final_stage = os.path.join(staging_dir, f"src{sid}_{z_name}")
                                part_stage = f"{final_stage}.part"
                                dl_ok = False
                                last_err = None
                                for dl_try in range(2):
                                    try:
                                        with open(part_stage, "wb") as fp:
                                            dl_ftp.retrbinary(f"RETR {z_name}", fp.write)
                                        dl_size = os.path.getsize(part_stage)
                                        if dl_size <= 0:
                                            raise IOError("Ukuran file hasil download 0 byte.")
                                        os.replace(part_stage, final_stage)
                                        staged_ftp_paths[(sid, z_name)] = final_stage
                                        staged_files_created.append(final_stage)
                                        self.log_console(f"[DOWNLOAD OK] {s_lbl} {z_name} ({format_bytes(dl_size)})")
                                        dl_ready_q.put(("OK", item_t, None))
                                        dl_ok = True
                                        break
                                    except Exception as dl_err:
                                        last_err = dl_err
                                        if os.path.exists(part_stage):
                                            try:
                                                os.remove(part_stage)
                                            except OSError:
                                                pass
                                        if dl_try == 0 and not self.stop_requested:
                                            try:
                                                self._safe_close(dl_ftp)
                                                dl_ftp = FTP()
                                                dl_ftp.connect(scfg_s["host"], int(scfg_s["port"]), timeout=30)
                                                dl_ftp.login(scfg_s["user"], scfg_s["pass"])
                                                dl_ftp.cwd(scfg_s["direktori"])
                                                continue
                                            except Exception:
                                                pass
                                        break
                                if not dl_ok:
                                    self.log_console(f"[ERROR] Gagal download {z_name} ({s_lbl}): {last_err}")
                                    dl_ready_q.put(("DL_ERR", item_t, str(last_err)))
                    finally:
                        self._safe_close(dl_ftp)
                        dl_ready_q.put(DL_SENTINEL)

                threading.Thread(target=_ftp_download_worker, daemon=True).start()
            else:
                dl_ready_q.put(DL_SENTINEL)

            if to_process and not self.stop_requested:
                self.log_console(f"[EKSTRAK & UPLOAD] Memproses {len(to_process)} arsip (batch maks {MULTI_ZIP_BATCH_SIZE} ZIP / {MULTI_ZIP_MAX_ROWS:,} baris)...")

            def _extract_archive_from_disk(scfg, src_label, zip_name, meta, src_arc_size, src_mtime):
                local_skips = 0
                tipe = (scfg.get("tipe_sumber") or "FTP").upper()
                if tipe == "LOKAL":
                    local_zip_path = os.path.join(scfg["direktori"], zip_name)
                else:
                    local_zip_path = staged_ftp_paths.get((scfg["id"], zip_name))
                    if not local_zip_path or not os.path.isfile(local_zip_path):
                        raise FileNotFoundError(f"File download lokal tidak ditemukan: {zip_name}")

                if src_arc_size == 0 and os.path.isfile(local_zip_path):
                    src_arc_size = os.path.getsize(local_zip_path)

                logged_map = bulk_logs_by_zip.get(zip_name, {})
                logged_valid_files = {k: v for k, v in logged_map.items() if k != "(ARSIP ZIP)"}

                parsed_entries = []
                log_updates_only = []
                empty_log_entries = []

                if meta.get("is_file_t"):
                    if tipe != "LOKAL":
                        raise ValueError("File T hanya boleh diproses dari direktori lokal.")
                    file_t_rules = [r for r in file_rules if _is_file_t_rule(r.get("nama_file"))]
                    if len(file_t_rules) != 1:
                        raise ValueError(
                            f"File T memerlukan tepat satu aturan Prefix FileT; ditemukan {len(file_t_rules)}."
                        )

                    inner_crc = _file_crc32(local_zip_path)
                    inner_size = os.path.getsize(local_zip_path)
                    prev = logged_valid_files.get(zip_name)
                    rule = file_t_rules[0]
                    table_target = resolve_pattern(rule["nama_table"], meta)
                    safe_table_preview = sanitize_identifier(table_target)
                    target_changed = (
                        prev is not None
                        and str(prev.get("nama_table") or "").lower() != safe_table_preview.lower()
                    )
                    if target_changed:
                        self.log_console(
                            f"[FILE T] Target tabel berubah dari `{prev.get('nama_table')}` "
                            f"menjadi `{safe_table_preview}`; file akan diproses ulang."
                        )
                    if prev and prev["status"] == "SUCCESS" and not target_changed:
                        prev_crc = int(prev.get("inner_crc") or 0)
                        prev_size = int(prev.get("file_size") or 0)
                        if prev_crc > 0 and prev_crc == inner_crc and prev_size == inner_size:
                            if (
                                int(prev.get("archive_size") or 0) != src_arc_size
                                or prev.get("file_mtime") != src_mtime
                            ):
                                log_updates_only.append(
                                    (src_arc_size, inner_crc, src_mtime, zip_name, zip_name)
                                )
                            return parsed_entries, log_updates_only, empty_log_entries, 1

                    raw_cols, raw_rows = parse_delimited_stream(lambda: open(local_zip_path, "rb"))
                    if not raw_cols:
                        return parsed_entries, log_updates_only, empty_log_entries, 1

                    final_cols, final_rows, store_col_name = self._prepare_columns_for_store(
                        raw_cols,
                        raw_rows,
                        meta["kode_toko"],
                        table_pattern=rule["nama_table"],
                        resolved_table_name=safe_table_preview,
                        store_col_default="KODE_TOKO",
                        add_date_if_missing=False
                    )
                    parsed_entries.append({
                        "rule_id": rule["id"],
                        "src_label": src_label,
                        "zip_name": zip_name,
                        "inner_base": zip_name,
                        "meta": meta,
                        "table_target": table_target,
                        "safe_table_preview": safe_table_preview,
                        "final_cols": final_cols,
                        "final_rows": final_rows,
                        "store_col_name": store_col_name,
                        "src_arc_size": src_arc_size,
                        "inner_size": inner_size,
                        "inner_crc": inner_crc,
                        "src_mtime": src_mtime,
                        "is_update": bool(prev)
                    })
                    return parsed_entries, log_updates_only, empty_log_entries, local_skips

                with zipfile.ZipFile(local_zip_path, "r") as zf:
                    zip_infos = {os.path.basename(zi.filename): zi for zi in zf.infolist() if not zi.is_dir()}
                    sorted_rules = sorted(
                        file_rules,
                        key=lambda r: len(resolve_pattern(r["nama_file"], meta)),
                        reverse=True
                    )
                    matched_inners = set()

                    for rule in sorted_rules:
                        if self.stop_requested:
                            break
                        prefix_target = resolve_pattern(rule["nama_file"], meta).lower()
                        table_target = resolve_pattern(rule["nama_table"], meta)

                        for inner_base, zinfo in zip_infos.items():
                            if inner_base in matched_inners:
                                continue
                            if not inner_base.lower().startswith(prefix_target):
                                continue
                            matched_inners.add(inner_base)
                            inner_size = int(zinfo.file_size)
                            inner_crc = int(zinfo.CRC)
                            prev = logged_valid_files.get(inner_base)

                            if prev and prev["status"] == "SUCCESS":
                                if mode_idx == 0:
                                    local_skips += 1
                                    continue
                                elif mode_idx == 1:
                                    prev_crc = int(prev.get("inner_crc") or 0)
                                    prev_fsize = int(prev.get("file_size") or 0)
                                    if (prev_crc > 0 and prev_crc == inner_crc and prev_fsize == inner_size) or (
                                        prev_crc == 0 and prev_fsize == inner_size and int(prev.get("archive_size") or 0) == src_arc_size
                                    ):
                                        if prev_crc == 0 or int(prev.get("archive_size") or 0) == 0:
                                            log_updates_only.append((src_arc_size, inner_crc, src_mtime, zip_name, inner_base))
                                        local_skips += 1
                                        continue

                            raw_cols, raw_rows = parse_delimited_stream(
                                lambda z_fn=zinfo.filename: zf.open(z_fn, "r")
                            )
                            if not raw_cols:
                                local_skips += 1
                                continue

                            safe_table_preview = sanitize_identifier(table_target)
                            raw_rows, skipped_old_rows = self._filter_harian_rows_by_period(
                                raw_cols,
                                raw_rows,
                                meta,
                                tgl_dari_str=tgl_dari_str,
                                tgl_sampai_str=tgl_sampai_str,
                                rule_name=rule.get("nama_file", ""),
                                table_name=rule.get("nama_table", ""),
                                inner_name=inner_base
                            )
                            if not raw_rows:
                                local_skips += 1
                                empty_log_entries.append((
                                    src_label, zip_name, inner_base, meta["kode_toko"],
                                    meta["tgl_str"], safe_table_preview, src_arc_size,
                                    inner_size, inner_crc, src_mtime,
                                    f"0 baris sesuai periode (dibuang {skipped_old_rows} baris lama)",
                                    datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                                ))
                                continue

                            final_cols, final_rows, store_col_name = self._prepare_columns_for_store(
                                raw_cols,
                                raw_rows,
                                meta["kode_toko"],
                                tgl_str=meta["tgl_str"],
                                table_pattern=rule["nama_table"],
                                resolved_table_name=safe_table_preview
                            )
                            parsed_entries.append({
                                "rule_id": rule["id"],
                                "src_label": src_label,
                                "zip_name": zip_name,
                                "inner_base": inner_base,
                                "meta": meta,
                                "table_target": table_target,
                                "safe_table_preview": safe_table_preview,
                                "final_cols": final_cols,
                                "final_rows": final_rows,
                                "store_col_name": store_col_name,
                                "src_arc_size": src_arc_size,
                                "inner_size": inner_size,
                                "inner_crc": inner_crc,
                                "src_mtime": src_mtime,
                                "is_update": bool(prev)
                            })

                return parsed_entries, log_updates_only, empty_log_entries, local_skips

            verified_tables_in_run = set()
            pending_rule_locks = {}  # {rule_id: [(col_name, sql_type), ...]}

            def _save_rule_lock_to_db(rule_id, col_defs):
                nonlocal ctrl_conn
                try:
                    ctrl_conn = self._ensure_conn_alive(ctrl_conn, self.get_control_conn)
                    json_str = json.dumps(col_defs)
                    with ctrl_conn.cursor() as ccur:
                        ccur.execute(
                            "UPDATE master_nama_file SET schema_locked='y', locked_columns_json=%s WHERE id=%s",
                            (json_str, int(rule_id))
                        )
                    ctrl_conn.commit()
                    if rule_id in rules_by_id:
                        rules_by_id[rule_id]["schema_locked"] = "y"
                        rules_by_id[rule_id]["locked_columns_json"] = json_str
                except Exception as lk_err:
                    self.log_console(f"[WARN] Gagal menyimpan kunci kolom rule #{rule_id}: {lk_err}")

            def _ensure_cached_schema(entry):
                tbl_key = entry["safe_table_preview"].lower()
                safe_tbl = entry["safe_table_preview"]
                rule_obj = rules_by_id.get(entry.get("rule_id"))
                should_recreate = recreate_on_force and (tbl_key not in recreated_tables_done)

                # =============================================================
                # FAST PATH: SKEMA SUDAH DIKUNCI DI master_nama_file
                # =============================================================
                if (
                    not should_recreate
                    and rule_obj
                    and (rule_obj.get("schema_locked") or "n").lower() == "y"
                    and rule_obj.get("locked_columns_json")
                ):
                    try:
                        locked_defs = json.loads(rule_obj["locked_columns_json"])
                    except Exception:
                        locked_defs = None

                    if locked_defs:
                        locked_defs_changed = False
                        for definition in locked_defs:
                            if _is_ddmmyyyy_text_date_column(safe_tbl, definition[0]) and definition[1].upper() != "VARCHAR(10)":
                                definition[1] = "VARCHAR(10)"
                                locked_defs_changed = True
                        if locked_defs_changed:
                            _save_rule_lock_to_db(rule_obj["id"], locked_defs)
                        locked_map_lower = {c.lower(): (c, t) for c, t in locked_defs}
                        new_cols = [fc for fc in entry["final_cols"] if fc.lower() not in locked_map_lower]

                        if tbl_key not in verified_tables_in_run:
                            with target_conn.cursor() as cur:
                                col_ddl = [_build_column_definition(c, t) for c, t in locked_defs]
                                _, tbl_cs_clause = _get_ddl_charset_clauses(target_conn)
                                cur.execute(
                                    f"CREATE TABLE IF NOT EXISTS `{safe_tbl}` ({', '.join(col_ddl)}) "
                                    f"ENGINE=InnoDB {tbl_cs_clause}"
                                )

                        if new_cols:
                            new_col_indices = [i for i, fc in enumerate(entry["final_cols"]) if fc in new_cols]
                            sub_rows = [[r[i] for i in new_col_indices] for r in entry["final_rows"]]
                            new_defs = infer_locked_column_defs(new_cols, sub_rows, safe_tbl)
                            with target_conn.cursor() as cur:
                                cur.execute(f"SHOW COLUMNS FROM `{safe_tbl}`")
                                db_existing = {r["Field"].lower() for r in cur.fetchall()}
                                add_clauses = []
                                for nc_name, nc_type in new_defs:
                                    if nc_name.lower() not in db_existing:
                                        add_clauses.append(
                                            f"ADD COLUMN {_build_column_definition(nc_name, nc_type)}"
                                        )
                                if add_clauses:
                                    cur.execute(f"ALTER TABLE `{safe_tbl}` {', '.join(add_clauses)}")
                                    self.log_console(f"[UPDATE VERSI] `{safe_tbl}` + kolom baru: {', '.join(new_cols)}")
                            locked_defs.extend(new_defs)
                            _save_rule_lock_to_db(rule_obj["id"], locked_defs)

                        with target_conn.cursor() as cur:
                            self._ensure_special_date_text_columns(cur, safe_tbl)
                            cur.execute(f"SHOW COLUMNS FROM `{safe_tbl}`")
                            column_rows = cur.fetchall()
                            insert_defaults = _non_null_column_defaults(column_rows)

                        active_types = {
                            row["Field"]: row["Type"].upper()
                            for row in column_rows
                        }
                        all_locked_cols = [c for c, _ in locked_defs]
                        actual_store = locked_map_lower.get(entry["store_col_name"].lower(), (entry["store_col_name"], ""))[0]
                        date_col = None
                        for cand in DATE_COL_CANDIDATES:
                            for c, t in locked_defs:
                                actual_type = active_types.get(c, t).upper()
                                if c.upper() == cand and (
                                    actual_type.startswith(("DATE", "DATETIME", "TIMESTAMP"))
                                    or _is_ddmmyyyy_text_date_column(safe_tbl, c)
                                    or _is_monthly_text_date_column(safe_tbl, c, actual_type)
                                ):
                                    date_col = c
                                    break
                            if date_col:
                                break
                        if not date_col:
                            for c, t in locked_defs:
                                actual_type = active_types.get(c, t).upper()
                                if (
                                    actual_type.startswith(("DATE", "DATETIME", "TIMESTAMP"))
                                    and is_date_column_name(c)
                                ) or _is_monthly_text_date_column(safe_tbl, c, actual_type):
                                    date_col = c
                                    break

                        if tbl_key not in verified_tables_in_run or new_cols:
                            with target_conn.cursor() as cur:
                                self._ensure_join_indexes(cur, safe_tbl, all_locked_cols, active_types, actual_store, date_col, minimal=True)
                            verified_tables_in_run.add(tbl_key)

                        res = (safe_tbl, active_types, date_col, insert_defaults)
                        table_schema_cache[tbl_key] = res
                        return res

                # =============================================================
                # LEARNING PATH: UPLOAD PERTAMA / FILE BARU (BELUM DIKUNCI)
                # =============================================================
                inferred_info = infer_column_sql_types(
                    entry["final_cols"], entry["final_rows"], entry["table_target"]
                )
                if not should_recreate and tbl_key in table_schema_cache:
                    s_tbl, cached_types, cached_date_col, cached_defaults = table_schema_cache[tbl_key]
                    cached_lower = {k.lower(): k for k in cached_types.keys()}
                    needs_alter = False
                    for fc in entry["final_cols"]:
                        if fc.lower() not in cached_lower:
                            needs_alter = True
                            break
                        nw_t, is_empty_unk = inferred_info.get(fc, ("VARCHAR(30)", True))
                        if resolve_wider_sql_type(cached_types[cached_lower[fc.lower()]], nw_t, is_new_empty=is_empty_unk):
                            needs_alter = True
                            break
                    if not needs_alter:
                        return s_tbl, cached_types, cached_date_col, cached_defaults

                res = self._sync_target_table_schema(
                    target_conn,
                    entry["table_target"],
                    entry["final_cols"],
                    inferred_info,
                    entry["store_col_name"],
                    recreate_table=should_recreate
                )
                if should_recreate:
                    recreated_tables_done.add(tbl_key)
                table_schema_cache[tbl_key] = res
                verified_tables_in_run.add(tbl_key)

                if rule_obj:
                    r_id = rule_obj["id"]
                    existing_defs = pending_rule_locks.get(r_id, [])
                    seen_cols = {c.lower(): idx for idx, (c, _) in enumerate(existing_defs)}
                    merged_defs = list(existing_defs)
                    for c, t in res[1].items():
                        cl = c.lower()
                        if cl in seen_cols:
                            merged_defs[seen_cols[cl]] = [c, t]
                        else:
                            seen_cols[cl] = len(merged_defs)
                            merged_defs.append([c, t])
                    pending_rule_locks[r_id] = merged_defs
                return res

            def _apply_auto_widen_columns(safe_tbl, active_types, date_col, widen_needs, rule_obj):
                tbl_key = safe_tbl.lower()
                alter_clauses = []
                alter_logs = []
                for col_name, cand_type in widen_needs.items():
                    cur_type = active_types.get(col_name, "VARCHAR(30)")
                    wider = resolve_wider_sql_type(cur_type, cand_type, is_new_empty=False)
                    if wider:
                        alter_clauses.append(f"MODIFY COLUMN `{col_name}` {wider} NULL")
                        alter_logs.append(f"`{col_name}`: {cur_type} -> {wider}")
                        active_types[col_name] = wider.upper()

                if not alter_clauses:
                    return date_col

                with target_conn.cursor() as cur:
                    cur.execute(f"ALTER TABLE `{safe_tbl}` {', '.join(alter_clauses)}")
                self.log_console(f"[AUTO WIDEN] `{safe_tbl}`: {', '.join(alter_logs)}")

                if date_col and date_col in widen_needs and active_types.get(date_col, "").startswith("VARCHAR"):
                    date_col = None

                with target_conn.cursor() as cur:
                    cur.execute(f"SHOW COLUMNS FROM `{safe_tbl}`")
                    insert_defaults = _non_null_column_defaults(cur.fetchall())
                table_schema_cache[tbl_key] = (safe_tbl, active_types, date_col, insert_defaults)

                if rule_obj:
                    r_id = rule_obj["id"]
                    if (rule_obj.get("schema_locked") or "n").lower() == "y" and rule_obj.get("locked_columns_json"):
                        try:
                            ldefs = json.loads(rule_obj["locked_columns_json"])
                            for pair in ldefs:
                                if pair[0] in active_types:
                                    pair[1] = active_types[pair[0]]
                            _save_rule_lock_to_db(r_id, ldefs)
                        except Exception:
                            pass
                    elif r_id in pending_rule_locks:
                        for pair in pending_rule_locks[r_id]:
                            if pair[0] in active_types:
                                pair[1] = active_types[pair[0]]

                return date_col

            def _iter_safe_chunks(all_rows):
                max_bytes = max(256 * 1024, int(self._target_max_packet * 0.5))
                total_len = len(all_rows)
                i = 0
                while i < total_len:
                    end = min(i + INSERT_CHUNK_SIZE, total_len)
                    est_bytes = 0
                    safe_end = i
                    while safe_end < end:
                        row_est = 64
                        for cell in all_rows[safe_end]:
                            if cell is not None:
                                row_est += len(str(cell)) + 4
                        if safe_end > i and (est_bytes + row_est) > max_bytes:
                            break
                        est_bytes += row_est
                        safe_end += 1
                    yield all_rows[i:safe_end]
                    i = safe_end

            session_files_ok = 0
            session_files_err = 0

            def _commit_multi_zip_batch(zip_batch_items):
                nonlocal ctrl_conn, target_conn, session_files_ok
                all_entries = [ent for _, ents in zip_batch_items for ent in ents]
                if not all_entries:
                    return

                batch_desc = (
                    f"{len(zip_batch_items)} ZIP ({zip_batch_items[0][0][2]} .. {zip_batch_items[-1][0][2]})"
                    if len(zip_batch_items) > 1 else zip_batch_items[0][0][2]
                )
                prepared_items = None

                for attempt in range(2):
                    try:
                        target_conn = self._ensure_conn_alive(
                            target_conn, lambda: self._open_target_conn(sql_cfg, target_db=target_db)
                        )

                        if prepared_items is None:
                            temp_prepared = []
                            for ent in all_entries:
                                if ent.get("norm_rows") is None:
                                    safe_tbl, active_types, date_col, insert_defaults = _ensure_cached_schema(ent)
                                    actual_map = {k.lower(): k for k in active_types.keys()}
                                    insert_cols = [actual_map.get(c.lower(), c) for c in ent["final_cols"]]
                                    norm_rows, widen_needs, bad_stats = normalize_rows_accurate(
                                        ent["final_rows"], insert_cols, active_types,
                                        column_defaults=insert_defaults
                                    )
                                    if widen_needs:
                                        rule_obj = rules_by_id.get(ent.get("rule_id"))
                                        date_col = _apply_auto_widen_columns(
                                            safe_tbl, active_types, date_col, widen_needs, rule_obj
                                        )
                                        insert_defaults = table_schema_cache[safe_tbl.lower()][3]
                                        norm_rows, _, bad_stats = normalize_rows_accurate(
                                            ent["final_rows"], insert_cols, active_types,
                                            column_defaults=insert_defaults
                                        )
                                    if bad_stats:
                                        warn_parts = [
                                            f"{col} ({cnt}x {klbl}, cth: '{smpl}')"
                                            for col, (cnt, smpl, klbl) in bad_stats.items()
                                        ]
                                        self.log_console(
                                            f"[WARN DATA] {ent['zip_name']}/{ent['inner_base']}: {', '.join(warn_parts)} -> diisi NULL"
                                        )

                                    ent.pop("final_rows", None)
                                    ent["safe_table"] = safe_tbl
                                    ent["insert_cols"] = insert_cols
                                    ent["norm_rows"] = norm_rows
                                    ent["row_count"] = len(norm_rows)
                                    ent["_store_col_actual"] = actual_map.get(ent["store_col_name"].lower(), ent["store_col_name"])
                                    ent["_date_col_actual"] = date_col
                                    ent["_date_col_type"] = active_types.get(date_col, "DATE").upper() if date_col else ""
                                temp_prepared.append(ent)
                            prepared_items = temp_prepared

                        by_table = {}
                        for ent in prepared_items:
                            safe_tbl = ent["safe_table"]
                            insert_cols = ent["insert_cols"]
                            norm_rows = ent["norm_rows"]
                            date_col = ent["_date_col_actual"]
                            kdtk = ent["meta"]["kode_toko"]

                            grp = by_table.setdefault(safe_tbl, {
                                "store_col": ent["_store_col_actual"],
                                "date_col": date_col,
                                "date_col_type": ent["_date_col_type"],
                                "by_date_stores": {},      # {date_val: set(kode_toko)}
                                "stores_no_date": set(),   # set(kode_toko)
                                "stores_replace_all": set(),
                                "items": []
                            })

                            if ent["meta"].get("is_file_t"):
                                grp["stores_replace_all"].add(kdtk)
                            elif date_col and norm_rows:
                                d_idx = next((i for i, c in enumerate(insert_cols) if c.lower() == date_col.lower()), None)
                                if d_idx is not None:
                                    found_dates = set()
                                    for nr in norm_rows:
                                        date_key = _replacement_date_key(
                                            nr[d_idx], ent["_date_col_type"]
                                        )
                                        if date_key:
                                            found_dates.add(date_key)
                                    if found_dates:
                                        for dv in found_dates:
                                            grp["by_date_stores"].setdefault(dv, set()).add(kdtk)
                                    else:
                                        grp["stores_no_date"].add(kdtk)
                                else:
                                    grp["stores_no_date"].add(kdtk)
                            else:
                                grp["stores_no_date"].add(kdtk)

                            grp["items"].append(ent)

                        with target_conn.cursor() as tcur:
                            for safe_tbl, grp in by_table.items():
                                scol = grp["store_col"]
                                dcol = grp["date_col"]
                                dtype = grp["date_col_type"]

                                if (
                                    _is_monthly_partition_table(safe_tbl)
                                    and not dcol
                                    and grp["stores_no_date"]
                                ):
                                    raise ValueError(
                                        f"Tabel bulanan `{safe_tbl}` tidak memiliki kolom tanggal yang dikenali; "
                                        "upload dibatalkan agar data tanggal lain tidak terhapus."
                                    )

                                # 1. Hapus data lama secara presisi per (tanggal, daftar_toko) memakai index komposit
                                if scol:
                                    if grp["stores_replace_all"]:
                                        st_list = sorted(grp["stores_replace_all"])
                                        st_ph = ", ".join(["%s"] * len(st_list))
                                        tcur.execute(
                                            f"DELETE FROM `{safe_tbl}` WHERE `{scol}` IN ({st_ph})",
                                            tuple(st_list)
                                        )

                                    for dv, st_set in sorted(grp["by_date_stores"].items()):
                                        st_list = sorted(st_set)
                                        st_ph = ", ".join(["%s"] * len(st_list))
                                        if dtype.startswith(("DATETIME", "TIMESTAMP")):
                                            tcur.execute(
                                                f"DELETE FROM `{safe_tbl}` WHERE `{scol}` IN ({st_ph}) AND `{dcol}` >= %s AND `{dcol}` < DATE_ADD(%s, INTERVAL 1 DAY)",
                                                (*st_list, dv, dv)
                                            )
                                        elif _is_text_sql_type(dtype):
                                            date_predicate = _text_date_match_predicate(dcol)
                                            date_params = (dv,) * len(MYSQL_TEXT_DATE_FORMATS)
                                            tcur.execute(
                                                f"DELETE FROM `{safe_tbl}` WHERE `{scol}` IN ({st_ph}) "
                                                f"AND ({date_predicate})",
                                                (*st_list, *date_params)
                                            )
                                        else:
                                            tcur.execute(
                                                f"DELETE FROM `{safe_tbl}` WHERE `{scol}` IN ({st_ph}) AND `{dcol}` = %s",
                                                (*st_list, dv)
                                            )

                                    if grp["stores_no_date"]:
                                        st_list = sorted(grp["stores_no_date"])
                                        st_ph = ", ".join(["%s"] * len(st_list))
                                        if dcol:
                                            tcur.execute(
                                                f"DELETE FROM `{safe_tbl}` WHERE `{scol}` IN ({st_ph}) AND `{dcol}` IS NULL",
                                                tuple(st_list)
                                            )
                                        else:
                                            tcur.execute(
                                                f"DELETE FROM `{safe_tbl}` WHERE `{scol}` IN ({st_ph})",
                                                tuple(st_list)
                                            )

                                # 2. Gabungkan baris lintas toko per signature kolom & insert sesuai batas max_allowed_packet
                                by_col_sig = {}
                                for ent in grp["items"]:
                                    if ent["norm_rows"]:
                                        sig = tuple(ent["insert_cols"])
                                        by_col_sig.setdefault(sig, []).extend(ent["norm_rows"])

                                for col_sig, all_rows in by_col_sig.items():
                                    cols_sql = ", ".join(f"`{c}`" for c in col_sig)
                                    ph_sql = ", ".join(["%s"] * len(col_sig))
                                    sql_ins = f"INSERT INTO `{safe_tbl}` ({cols_sql}) VALUES ({ph_sql})"
                                    for chunk in _iter_safe_chunks(all_rows):
                                        if self.stop_requested:
                                            raise InterruptedError("Proses dihentikan oleh pengguna.")
                                        tcur.executemany(sql_ins, chunk)
                                by_col_sig.clear()

                        # 1x COMMIT untuk seluruh batch multi-toko
                        target_conn.commit()
                        break

                    except InterruptedError:
                        raise
                    except Exception as db_err:
                        self._safe_rollback(target_conn)
                        if attempt == 0 and not self.stop_requested and is_mysql_conn_lost(db_err):
                            self.log_console(
                                f"[RETRY] Koneksi DB Data Harian terputus saat batch {batch_desc} "
                                f"({repr(db_err)}). Menyambung ulang 1x..."
                            )
                            self._safe_close(target_conn)
                            target_conn = None
                            time.sleep(1.0)
                            target_conn = self._open_target_conn(sql_cfg, target_db=target_db)
                            continue
                        raise

                # Bebaskan norm_rows dari RAM segera setelah COMMIT berhasil
                for ent in prepared_items:
                    ent.pop("norm_rows", None)

                # Catat seluruh log_upload batch dalam 1x executemany
                now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                log_params = [
                    (
                        ent["src_label"], ent["zip_name"], ent["inner_base"], ent["meta"]["kode_toko"],
                        ent["meta"]["tgl_str"], ent["safe_table"], ent["row_count"],
                        ent["src_arc_size"], ent["inner_size"], ent["inner_crc"], ent["src_mtime"],
                        "Re-upload/Update" if ent["is_update"] else "Upload Baru", now_str
                    )
                    for ent in prepared_items
                ]

                for log_attempt in range(2):
                    try:
                        ctrl_conn = self._ensure_conn_alive(ctrl_conn, self.get_control_conn)
                        with ctrl_conn.cursor() as ccur:
                            ccur.executemany("""
                                INSERT INTO log_upload
                                (sumber_ftp, nama_file_zip, nama_file_dalam, kode_toko, tgl_data, nama_table, jumlah_baris, archive_size, file_size, inner_crc, file_mtime, status, keterangan, uploaded_at)
                                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'SUCCESS', %s, %s)
                                ON DUPLICATE KEY UPDATE
                                    sumber_ftp=VALUES(sumber_ftp),
                                    nama_table=VALUES(nama_table),
                                    jumlah_baris=VALUES(jumlah_baris),
                                    archive_size=VALUES(archive_size),
                                    file_size=VALUES(file_size),
                                    inner_crc=VALUES(inner_crc),
                                    file_mtime=VALUES(file_mtime),
                                    status='SUCCESS',
                                    keterangan=VALUES(keterangan),
                                    uploaded_at=VALUES(uploaded_at)
                            """, log_params)
                        ctrl_conn.commit()
                        break
                    except Exception as ctrl_err:
                        if log_attempt == 0 and not self.stop_requested and is_mysql_conn_lost(ctrl_err):
                            self._safe_close(ctrl_conn)
                            ctrl_conn = None
                            time.sleep(0.5)
                            ctrl_conn = self.get_control_conn()
                            continue
                        raise

                session_files_ok += len(prepared_items)
                self.inc_stat("file_ok", len(prepared_items))
                for ent in prepared_items:
                    self.add_monitor_row(
                        ent["src_label"], ent["zip_name"], ent["meta"]["kode_toko"],
                        ent["inner_base"], ent["safe_table"], ent["row_count"],
                        format_bytes(ent["inner_size"]), "UPDATED" if ent["is_update"] else "SUCCESS"
                    )
                total_rows_batch = sum(e["row_count"] for e in prepared_items)
                self.log_console(
                    f"[BATCH OK] {batch_desc} -> {len(prepared_items)} file ({total_rows_batch:,} baris) tersimpan."
                )

            # Prefetch pembacaan & ekstraksi ZIP dari disk (kapasitas antrean hemat RAM)
            self._ensure_control_indexes(ctrl_conn)
            prefetch_q = queue.Queue(maxsize=PREFETCH_QUEUE_SIZE)
            SENTINEL = object()

            def _process_one_archive(item_args):
                scfg_i, src_lbl_i, zip_n_i, meta_i, s_arc_i, s_mt_i = item_args
                try:
                    entries, crc_upd, empty_logs, local_skips = _extract_archive_from_disk(
                        scfg_i, src_lbl_i, zip_n_i, meta_i, s_arc_i, s_mt_i
                    )
                    prefetch_q.put(("OK", item_args, entries, crc_upd, empty_logs, local_skips, None))
                except Exception as arc_err:
                    prefetch_q.put(("ERR", item_args, None, None, None, 0, arc_err))

            def _disk_prefetch_producer():
                try:
                    for item_args in local_items:
                        if self.stop_requested:
                            break
                        _process_one_archive(item_args)

                    while True:
                        pkt_dl = dl_ready_q.get()
                        if pkt_dl is DL_SENTINEL:
                            break
                        if self.stop_requested:
                            continue
                        dl_kind, item_args, dl_err = pkt_dl
                        if dl_kind == "DL_ERR":
                            prefetch_q.put(("DL_ERR", item_args, None, None, None, 0, dl_err))
                        else:
                            _process_one_archive(item_args)
                finally:
                    prefetch_q.put(SENTINEL)

            threading.Thread(target=_disk_prefetch_producer, daemon=True).start()

            zip_batch_buffer = []
            crc_upd_buffer = []
            buffered_rows = 0
            staged_cleaned_count = 0

            def _cleanup_batch_staging(batch_items):
                nonlocal staged_cleaned_count
                for b_item_args, _ in batch_items:
                    b_scfg = b_item_args[0]
                    if (b_scfg.get("tipe_sumber") or "FTP").upper() == "FTP":
                        fp = staged_ftp_paths.pop((b_scfg["id"], b_item_args[2]), None)
                        if fp and os.path.isfile(fp):
                            try:
                                os.remove(fp)
                                staged_cleaned_count += 1
                            except OSError:
                                pass

            def _flush_zip_batch():
                nonlocal ctrl_conn, target_conn, zip_batch_buffer, crc_upd_buffer, buffered_rows, session_files_err
                if crc_upd_buffer:
                    try:
                        ctrl_conn = self._ensure_conn_alive(ctrl_conn, self.get_control_conn)
                        with ctrl_conn.cursor() as ucur:
                            ucur.executemany(
                                "UPDATE log_upload SET archive_size=%s, inner_crc=%s, file_mtime=%s WHERE nama_file_zip=%s AND nama_file_dalam=%s",
                                crc_upd_buffer
                            )
                        ctrl_conn.commit()
                    except Exception as crc_update_err:
                        self.log_console(
                            f"[WARN] Gagal menyimpan metadata Smart Update; arsip dapat "
                            f"diperiksa ulang pada sinkronisasi berikutnya: {crc_update_err}"
                        )
                    else:
                        crc_upd_buffer = []

                if not zip_batch_buffer:
                    buffered_rows = 0
                    return

                batch_to_run = list(zip_batch_buffer)
                zip_batch_buffer = []
                buffered_rows = 0

                try:
                    target_conn = self._ensure_conn_alive(
                        target_conn, lambda: self._open_target_conn(sql_cfg, target_db=target_db)
                    )
                    _commit_multi_zip_batch(batch_to_run)
                except InterruptedError:
                    self._safe_rollback(target_conn)
                    raise
                except Exception as bulk_err:
                    # Fallback jika 1 batch multi-toko gagal: pecah per ZIP, lalu per file agar error terisolasi
                    self.log_console(f"[WARN] Batch {len(batch_to_run)} ZIP gagal ({repr(bulk_err)}), memecah per ZIP...")
                    self._safe_rollback(target_conn)
                    for b_item_args, b_entries in batch_to_run:
                        if self.stop_requested:
                            break
                        try:
                            _commit_multi_zip_batch([(b_item_args, b_entries)])
                        except Exception:
                            self._safe_rollback(target_conn)
                            _, b_src_label, b_zip_name, b_meta, b_arc_size, b_mtime = b_item_args
                            for ent in b_entries:
                                if self.stop_requested:
                                    break
                                try:
                                    _commit_multi_zip_batch([(b_item_args, [ent])])
                                except Exception as single_err:
                                    self._safe_rollback(target_conn)
                                    ent.pop("final_rows", None)
                                    ent.pop("norm_rows", None)
                                    session_files_err += 1
                                    self.inc_stat("file_err", 1)
                                    self.add_monitor_row(
                                        b_src_label, b_zip_name, b_meta["kode_toko"],
                                        ent["inner_base"], ent["table_target"], 0,
                                        format_bytes(ent["inner_size"]), f"ERROR: {single_err}"
                                    )
                                    self.log_console(f"[ERROR] {b_zip_name}/{ent['inner_base']}: {repr(single_err)}")
                                    ctrl_conn = self._record_failed_log(
                                        ctrl_conn, b_src_label, b_zip_name, ent["inner_base"], b_meta,
                                        ent["table_target"], b_arc_size, ent["inner_size"],
                                        ent["inner_crc"], b_mtime, str(single_err)
                                    )
                finally:
                    _cleanup_batch_staging(batch_to_run)

            while True:
                pkt = prefetch_q.get()
                if pkt is SENTINEL:
                    break
                if self.stop_requested:
                    continue

                kind, item_args, entries, crc_upd, empty_logs, local_skips, arc_err = pkt
                scfg, src_label, zip_name, meta, src_arc_size, src_mtime = item_args
                processed_done += 1
                if local_skips:
                    skip_counter += local_skips

                self.set_status(f"[Upload {processed_done}/{total_zips}] Memproses {zip_name} ({meta['kode_toko']})...")

                if kind == "DL_ERR":
                    ctrl_conn = self._record_failed_log(
                        ctrl_conn, src_label, zip_name, "(DOWNLOAD FTP)", meta, "-", src_arc_size, 0, 0, src_mtime, str(arc_err)
                    )
                    self.add_monitor_row(src_label, zip_name, meta["kode_toko"], "(DOWNLOAD FTP)", "-", 0, "-", f"ERROR: {arc_err}")
                    session_files_err += 1
                    self.inc_stat("file_err", 1)
                elif kind == "ERR":
                    self.log_console(f"[ERROR] {zip_name} ({src_label}): {arc_err}")
                    ctrl_conn = self._record_failed_log(ctrl_conn, src_label, zip_name, "(ARSIP ZIP)", meta, "-", src_arc_size, 0, 0, src_mtime, str(arc_err))
                    self.add_monitor_row(src_label, zip_name, meta["kode_toko"], "(ARSIP ZIP)", "-", 0, "-", f"ERROR: {arc_err}")
                    session_files_err += 1
                    self.inc_stat("file_err", 1)
                    _cleanup_batch_staging([(item_args, [])])
                else:
                    if empty_logs:
                        try:
                            ctrl_conn = self._ensure_conn_alive(ctrl_conn, self.get_control_conn)
                            with ctrl_conn.cursor() as ecur:
                                ecur.executemany("""
                                    INSERT INTO log_upload
                                    (sumber_ftp, nama_file_zip, nama_file_dalam, kode_toko, tgl_data, nama_table, jumlah_baris, archive_size, file_size, inner_crc, file_mtime, status, keterangan, uploaded_at)
                                    VALUES (%s, %s, %s, %s, %s, %s, 0, %s, %s, %s, %s, 'SUCCESS', %s, %s)
                                    ON DUPLICATE KEY UPDATE
                                        sumber_ftp=VALUES(sumber_ftp),
                                        nama_table=VALUES(nama_table),
                                        jumlah_baris=0,
                                        archive_size=VALUES(archive_size),
                                        file_size=VALUES(file_size),
                                        inner_crc=VALUES(inner_crc),
                                        file_mtime=VALUES(file_mtime),
                                        status='SUCCESS',
                                        keterangan=VALUES(keterangan),
                                        uploaded_at=VALUES(uploaded_at)
                                """, empty_logs)
                            ctrl_conn.commit()
                        except Exception as elog_err:
                            self.log_console(f"[WARN] Gagal mencatat log kosong {zip_name}: {elog_err}")
                    if crc_upd:
                        crc_upd_buffer.extend(crc_upd)
                    if entries:
                        zip_batch_buffer.append((item_args, entries))
                        buffered_rows += sum(len(e["final_rows"]) for e in entries)
                    else:
                        _cleanup_batch_staging([(item_args, [])])

                    if len(zip_batch_buffer) >= MULTI_ZIP_BATCH_SIZE or buffered_rows >= MULTI_ZIP_MAX_ROWS:
                        try:
                            _flush_zip_batch()
                        except InterruptedError:
                            break

                sc_snap = skip_counter
                pd_snap = processed_done
                self.after(0, lambda v=pd_snap, sc=sc_snap: (
                    self.progress.configure(value=v),
                    self.stat_vars["file_skip"].set(str(sc))
                ))

            # Flush sisa antrean terakhir yang jumlahnya < MULTI_ZIP_BATCH_SIZE
            if not self.stop_requested:
                try:
                    _flush_zip_batch()
                except InterruptedError:
                    pass

            if pending_rule_locks and not self.stop_requested:
                for r_id, col_defs in pending_rule_locks.items():
                    _save_rule_lock_to_db(r_id, col_defs)
                self.log_console(f"[SCHEMA LOCK] {len(pending_rule_locks)} aturan tabel berhasil dikunci untuk upload tanggal berikutnya.")
                self.after(0, self.load_master_files)

            # Bersihkan sisa file download di staging lokal
            if staged_files_created:
                deleted_cnt = staged_cleaned_count
                for fp in staged_files_created:
                    if os.path.isfile(fp):
                        try:
                            os.remove(fp)
                            deleted_cnt += 1
                        except OSError:
                            pass
                staged_files_created.clear()
                if deleted_cnt > 0:
                    self.log_console(
                        f"[BERSIHKAN STAGING] {deleted_cnt} file download sementara di `_staging_ftp` "
                        f"telah dihapus (file di FTP & folder sumber tetap utuh)."
                    )

            if not self.stop_requested:
                self._source_snapshots.update(new_snapshots)

            self.set_status("Proses selesai." if not self.stop_requested else "Proses dihentikan oleh pengguna.", force=True)
            if self.stop_requested:
                self.log_console("=== PROSES DIHENTIKAN OLEH PENGGUNA ===")
            elif not is_auto or session_files_ok > 0:
                self.log_console("=== PROSES SELESAI ===")

            if not is_auto or session_files_ok > 0 or session_files_err > 0:
                self.load_upload_logs_async()
                self.refresh_per_table_monitor_async()

        except Exception as e:
            self.log_console(f"[FATAL ERROR] {repr(e)}\n{traceback.format_exc()}")
            self.set_status(f"Error: {e}", force=True)
            if not is_auto:
                self.after(0, lambda err_txt=str(e): messagebox.showerror("Error Proses", err_txt))
        finally:
            self._safe_close(ftp)
            self._safe_close(ctrl_conn)
            self._restore_target_session(target_conn)
            self._safe_close(target_conn)
            self._cleanup_staging_files(staged_files_created)

            self.is_running = False
            self.after(0, lambda: self.btn_start.configure(state="normal"))
            self.after(0, lambda: self.btn_stop.configure(state="disabled"))

            if self._retrigger_after_current and self.var_auto_watch.get() and not self.stop_requested:
                self._retrigger_after_current = False
                self.after(200, lambda: self.start_upload(is_auto=True, use_pending_only=True))

if __name__ == "__main__":
    app = StoreUploaderApp()
    app.mainloop()