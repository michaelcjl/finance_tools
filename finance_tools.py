#!/usr/bin/env python3
"""
finance_tools.py - 多数据源统一金融数据接口（免费免注册）

数据源（按能力自动 fallback）:
  - 东方财富 (East Money): 指数成分股、分红详情、实时行情
  - 新浪财经 (Sina):       指数成分股、分红详情
  - 腾讯财经 (Tencent):    实时行情（成分股/分红需组合其他源）
  - 通达信   (Tongdaxin):  除权除息、K线、期货；本地板块文件可查成分股

依赖:
  pip install pandas requests akshare efinance pytdx openpyxl

用法:
  python finance_tools.py
  python finance_tools.py --index 399324 --symbol 000858 --years 5
  python finance_tools.py --etf all --export-file etf_all.xlsx
  python finance_tools.py --etf 510300,159915 --export-file etf.csv
  python finance_tools.py --symbol 000858 --years 5 --export-file div.xlsx
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Optional

import pandas as pd
import requests

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 常量 & 数据结构
# ---------------------------------------------------------------------------

TDX_SERVERS = [
    ("119.147.212.81", 7709),
    ("114.80.63.12", 7709),
    ("218.75.126.9", 7709),
]

INDEX_CONSTITUENT_COLUMNS = ["code", "name", "index_code", "weight"]
DIVIDEND_COLUMNS = [
    "code",
    "name",
    "report_period",
    "cash_div_per_10",
    "stock_bonus_per_10",
    "transfer_per_10",
    "total_shares",
    "cash_div_total_yuan",
    "cash_div_total_yi",
    "dividend_year",
    "ex_date",
    "record_date",
    "announce_date",
    "status",
]
DIVIDEND_ANNUAL_COLUMNS = [
    "code",
    "name",
    "dividend_year",
    "dividend_times",
    "cash_div_per_10_sum",
    "cash_div_total_yuan",
    "cash_div_total_yi",
]
ETF_COLUMNS = [
    "code",
    "name",
    "price",
    "change_pct",
    "change_amount",
    "volume",
    "turnover",
    "open",
    "high",
    "low",
    "prev_close",
    "amplitude",
    "turnover_rate",
    "volume_ratio",
    "iopv",
    "discount_rate",
    "latest_shares",
    "float_market_cap",
    "market_cap",
    "market_cap_yi",
    "data_date",
    "update_time",
]


class DataSource(str, Enum):
    EASTMONEY = "eastmoney"
    SINA = "sina"
    TENCENT = "tencent"
    TONGDAXIN = "tongdaxin"


@dataclass
class AttemptRecord:
    source: DataSource
    success: bool
    message: str = ""


@dataclass
class QueryResult:
    data: pd.DataFrame
    source: Optional[DataSource]
    query_type: str
    attempts: list[AttemptRecord] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.source is not None and not self.data.empty


def _pure_code(code: str) -> str:
    code = str(code).strip().upper()
    code = re.sub(r"^(SH|SZ|BJ)", "", code)
    code = code.split(".")[0]
    return code.zfill(6) if code.isdigit() else code


def _market_prefix(code: str) -> str:
    code = _pure_code(code)
    if code.startswith(("5", "6", "9")):
        return "sh"
    if code.startswith(("4", "8")):
        return "bj"
    return "sz"


def _tencent_code(code: str) -> str:
    return f"{_market_prefix(code)}{_pure_code(code)}"


def _tdx_market(code: str) -> int:
    return 1 if _market_prefix(code) == "sh" else 0


def _index_secid(index_code: str) -> str:
    """东财 secid: 深市指数 0.xxxxxx，沪市指数 1.xxxxxx"""
    code = _pure_code(index_code)
    if code.startswith(("000", "950")):
        return f"1.{code}"
    return f"0.{code}"


def _years_cutoff(years: int) -> pd.Timestamp:
    return pd.Timestamp(datetime.now() - timedelta(days=365 * years))


def _empty_df(columns: list[str]) -> pd.DataFrame:
    return pd.DataFrame(columns=columns)


def _to_yi(value: float | int | None) -> float | None:
    if value is None or pd.isna(value):
        return None
    return float(value) / 1e8


def _calc_cash_div_total(cash_div_per_10: float | None, total_shares: float | None) -> float | None:
    if cash_div_per_10 is None or total_shares is None:
        return None
    if pd.isna(cash_div_per_10) or pd.isna(total_shares):
        return None
    return float(cash_div_per_10) / 10.0 * float(total_shares)


def enrich_dividend(df: pd.DataFrame) -> pd.DataFrame:
    """补充分红总额、分红年度等字段。"""
    if df is None or df.empty:
        return _empty_df(DIVIDEND_COLUMNS)
    out = df.copy()
    for col in DIVIDEND_COLUMNS:
        if col not in out.columns:
            out[col] = pd.NA
    out["ex_date"] = pd.to_datetime(out["ex_date"], errors="coerce")
    out["total_shares"] = pd.to_numeric(out["total_shares"], errors="coerce")
    out["cash_div_per_10"] = pd.to_numeric(out["cash_div_per_10"], errors="coerce")
    out["cash_div_total_yuan"] = out.apply(
        lambda r: _calc_cash_div_total(r["cash_div_per_10"], r["total_shares"]),
        axis=1,
    )
    out["cash_div_total_yi"] = out["cash_div_total_yuan"].map(_to_yi)
    out["dividend_year"] = out["ex_date"].dt.year
    mask = out["dividend_year"].isna() & out["report_period"].notna()
    if mask.any():
        out.loc[mask, "dividend_year"] = pd.to_datetime(out.loc[mask, "report_period"], errors="coerce").dt.year
    return out.reindex(columns=DIVIDEND_COLUMNS)


def summarize_dividend_by_year(df: pd.DataFrame) -> pd.DataFrame:
    """按年度汇总分红：次数、每10股累计派息、现金分红总额（亿元）。"""
    enriched = enrich_dividend(df)
    if enriched.empty:
        return _empty_df(DIVIDEND_ANNUAL_COLUMNS)
    work = enriched.dropna(subset=["dividend_year"]).copy()
    if work.empty:
        return _empty_df(DIVIDEND_ANNUAL_COLUMNS)
    work["dividend_year"] = work["dividend_year"].astype(int)
    grouped = (
        work.groupby(["code", "dividend_year"], as_index=False)
        .agg(
            name=("name", "first"),
            dividend_times=("cash_div_per_10", "count"),
            cash_div_per_10_sum=("cash_div_per_10", "sum"),
            cash_div_total_yuan=("cash_div_total_yuan", "sum"),
        )
        .sort_values(["code", "dividend_year"])
        .reset_index(drop=True)
    )
    grouped["cash_div_total_yi"] = grouped["cash_div_total_yuan"].map(_to_yi)
    return grouped.reindex(columns=DIVIDEND_ANNUAL_COLUMNS)


def export_dataframe(df: pd.DataFrame, path: str, sheet_name: str = "data") -> str:
    """导出 CSV 或 Excel（根据扩展名自动判断）。"""
    export_df = df.copy()
    for col in export_df.columns:
        if pd.api.types.is_datetime64_any_dtype(export_df[col]):
            series = pd.to_datetime(export_df[col], errors="coerce")
            if hasattr(series.dt, "tz") and series.dt.tz is not None:
                series = series.dt.tz_localize(None)
            export_df[col] = series
    lower = path.lower()
    if lower.endswith((".xlsx", ".xls")):
        try:
            export_df.to_excel(path, index=False, sheet_name=sheet_name[:31], engine="openpyxl")
        except ImportError as exc:
            raise ImportError("导出 Excel 需要安装 openpyxl: pip install openpyxl") from exc
    else:
        if not lower.endswith(".csv"):
            path = f"{path}.csv"
        export_df.to_csv(path, index=False, encoding="utf-8-sig")
    return path


def _http_get_json(url: str, params: dict | None = None, headers: dict | None = None, timeout: int = 20) -> Any:
    default_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
    }
    if headers:
        default_headers.update(headers)
    resp = requests.get(url, params=params, headers=default_headers, timeout=timeout)
    resp.raise_for_status()
    text = resp.text.strip()
    if text.startswith("jQuery") or text.startswith("callback"):
        text = text[text.index("(") + 1 : text.rindex(")")]
    return json.loads(text) if text.startswith("{") or text.startswith("[") else text


# ---------------------------------------------------------------------------
# 各数据源适配器
# ---------------------------------------------------------------------------


class EastMoneyProvider:
    name = DataSource.EASTMONEY

    @staticmethod
    def get_index_constituents(index_code: str) -> pd.DataFrame:
        code = _pure_code(index_code)

        # 方式 1: push2 直连（最快，不依赖 efinance）
        try:
            url = "https://push2.eastmoney.com/api/qt/clist/get"
            params = {
                "pn": 1,
                "pz": 500,
                "po": 1,
                "np": 1,
                "fltt": 2,
                "invt": 2,
                "fid": "f3",
                "fs": f"b:{code}",
                "fields": "f12,f14,f2,f3",
            }
            payload = _http_get_json(
                url, params=params, headers={"Referer": "https://quote.eastmoney.com/"}, timeout=12
            )
            rows = (payload.get("data") or {}).get("diff") or []
            if rows:
                out = pd.DataFrame(
                    {
                        "code": [str(r.get("f12", "")).zfill(6) for r in rows],
                        "name": [r.get("f14", "") for r in rows],
                        "index_code": code,
                        "weight": pd.NA,
                    }
                )
                return out.drop_duplicates("code").reset_index(drop=True)
        except Exception as exc:
            logger.debug("push2 index constituents failed: %s", exc)

        # 方式 2: datacenter 指数成分
        try:
            url = "https://datacenter-web.eastmoney.com/api/data/v1/get"
            params = {
                "reportName": "RPT_INDEX_TS_COMPONENT",
                "columns": "SECURITY_CODE,SECURITY_NAME_ABBR,WEIGHT",
                "filter": f'(INDEX_CODE="{code}")',
                "pageSize": 500,
                "sortColumns": "SECURITY_CODE",
                "sortTypes": 1,
                "source": "WEB",
                "client": "WEB",
            }
            payload = _http_get_json(url, params=params, headers={"Referer": "https://data.eastmoney.com/"}, timeout=12)
            rows = (payload.get("result") or {}).get("data") or []
            if rows:
                raw = pd.DataFrame(rows)
                out = pd.DataFrame(
                    {
                        "code": raw["SECURITY_CODE"].astype(str).map(_pure_code),
                        "name": raw["SECURITY_NAME_ABBR"].astype(str),
                        "index_code": code,
                        "weight": pd.to_numeric(raw.get("WEIGHT"), errors="coerce"),
                    }
                )
                return out.drop_duplicates("code").reset_index(drop=True)
        except Exception as exc:
            logger.debug("datacenter index constituents failed: %s", exc)

        # 方式 3: efinance（可能较慢，加超时）
        def _efinance_members() -> pd.DataFrame:
            import efinance as ef

            df = ef.stock.get_members(index_code)
            if df is None or df.empty:
                return _empty_df(INDEX_CONSTITUENT_COLUMNS)
            code_col = next((c for c in df.columns if "代码" in c or c.lower() in ("code", "stock_code")), df.columns[0])
            name_col = next((c for c in df.columns if "名称" in c or c.lower() in ("name", "stock_name")), df.columns[1])
            return pd.DataFrame(
                {
                    "code": df[code_col].astype(str).map(_pure_code),
                    "name": df[name_col].astype(str),
                    "index_code": code,
                    "weight": pd.NA,
                }
            ).drop_duplicates("code").reset_index(drop=True)

        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(_efinance_members)
                return future.result(timeout=15)
        except FuturesTimeoutError:
            logger.debug("efinance get_members timeout")
        except Exception as exc:
            logger.debug("efinance get_members failed: %s", exc)

        return _empty_df(INDEX_CONSTITUENT_COLUMNS)

    @staticmethod
    def get_dividend_history(symbol: str, years: int = 5) -> pd.DataFrame:
        code = _pure_code(symbol)
        cutoff = _years_cutoff(years)

        # akshare 东财详情
        try:
            import akshare as ak

            df = ak.stock_fhps_detail_em(symbol=code)
            if df is not None and not df.empty:
                out = pd.DataFrame(
                    {
                        "code": code,
                        "name": pd.NA,
                        "report_period": df.get("报告期"),
                        "cash_div_per_10": pd.to_numeric(df.get("现金分红-现金分红比例"), errors="coerce"),
                        "stock_bonus_per_10": pd.to_numeric(df.get("送转股份-送股比例"), errors="coerce"),
                        "transfer_per_10": pd.to_numeric(df.get("送转股份-转股比例"), errors="coerce"),
                        "total_shares": pd.to_numeric(df.get("总股本"), errors="coerce"),
                        "ex_date": pd.to_datetime(df.get("除权除息日"), errors="coerce"),
                        "record_date": pd.to_datetime(df.get("股权登记日"), errors="coerce"),
                        "announce_date": pd.to_datetime(df.get("预案公告日"), errors="coerce"),
                        "status": df.get("方案进度"),
                    }
                )
                out = out[out["ex_date"].notna() & (out["ex_date"] >= cutoff)]
                return enrich_dividend(out.sort_values("ex_date").reset_index(drop=True))
        except Exception as exc:
            logger.debug("akshare stock_fhps_detail_em failed: %s", exc)

        # fallback: datacenter API
        url = "https://datacenter-web.eastmoney.com/api/data/v1/get"
        params = {
            "reportName": "RPT_SHAREBONUS_DET",
            "columns": "ALL",
            "filter": f'(SECURITY_CODE="{code}")',
            "pageSize": 100,
            "sortColumns": "EX_DIVIDEND_DATE",
            "sortTypes": -1,
            "source": "WEB",
            "client": "WEB",
        }
        payload = _http_get_json(url, params=params, headers={"Referer": "https://data.eastmoney.com/yjfp/"})
        rows = (payload.get("result") or {}).get("data") or []
        if not rows:
            return _empty_df(DIVIDEND_COLUMNS)
        raw = pd.DataFrame(rows)
        out = pd.DataFrame(
            {
                "code": code,
                "name": raw.get("SECURITY_NAME_ABBR"),
                "report_period": raw.get("REPORT_DATE"),
                "cash_div_per_10": pd.to_numeric(raw.get("CASH_DIV_TAX"), errors="coerce"),
                "stock_bonus_per_10": pd.to_numeric(raw.get("STOCK_DIV"), errors="coerce"),
                "transfer_per_10": pd.to_numeric(raw.get("TRANSFER_RATIO"), errors="coerce"),
                "total_shares": pd.to_numeric(raw.get("TOTAL_SHARES"), errors="coerce"),
                "ex_date": pd.to_datetime(raw.get("EX_DIVIDEND_DATE"), errors="coerce"),
                "record_date": pd.to_datetime(raw.get("RECORD_DATE"), errors="coerce"),
                "announce_date": pd.to_datetime(raw.get("NOTICE_DATE"), errors="coerce"),
                "status": raw.get("IMPL_PLAN_PROFILE"),
            }
        )
        out = out[out["ex_date"].notna() & (out["ex_date"] >= cutoff)]
        return enrich_dividend(out.sort_values("ex_date").reset_index(drop=True))

    @staticmethod
    def get_etf_list() -> pd.DataFrame:
        import akshare as ak

        df = ak.fund_etf_spot_em()
        if df is None or df.empty:
            return _empty_df(ETF_COLUMNS)
        out = pd.DataFrame(
            {
                "code": df["代码"].astype(str).map(_pure_code),
                "name": df["名称"].astype(str),
                "price": pd.to_numeric(df.get("最新价"), errors="coerce"),
                "change_pct": pd.to_numeric(df.get("涨跌幅"), errors="coerce"),
                "change_amount": pd.to_numeric(df.get("涨跌额"), errors="coerce"),
                "volume": pd.to_numeric(df.get("成交量"), errors="coerce"),
                "turnover": pd.to_numeric(df.get("成交额"), errors="coerce"),
                "open": pd.to_numeric(df.get("开盘价"), errors="coerce"),
                "high": pd.to_numeric(df.get("最高价"), errors="coerce"),
                "low": pd.to_numeric(df.get("最低价"), errors="coerce"),
                "prev_close": pd.to_numeric(df.get("昨收"), errors="coerce"),
                "amplitude": pd.to_numeric(df.get("振幅"), errors="coerce"),
                "turnover_rate": pd.to_numeric(df.get("换手率"), errors="coerce"),
                "volume_ratio": pd.to_numeric(df.get("量比"), errors="coerce"),
                "iopv": pd.to_numeric(df.get("IOPV实时估值"), errors="coerce"),
                "discount_rate": pd.to_numeric(df.get("基金折价率"), errors="coerce"),
                "latest_shares": pd.to_numeric(df.get("最新份额"), errors="coerce"),
                "float_market_cap": pd.to_numeric(df.get("流通市值"), errors="coerce"),
                "market_cap": pd.to_numeric(df.get("总市值"), errors="coerce"),
                "market_cap_yi": pd.to_numeric(df.get("总市值"), errors="coerce").map(_to_yi),
                "data_date": pd.to_datetime(df.get("数据日期"), errors="coerce"),
                "update_time": df.get("更新时间"),
            }
        )
        return out.drop_duplicates("code").reset_index(drop=True)


class SinaProvider:
    name = DataSource.SINA

    @staticmethod
    def get_index_constituents(index_code: str) -> pd.DataFrame:
        import akshare as ak

        df = ak.index_stock_cons(symbol=_pure_code(index_code))
        if df is None or df.empty:
            return _empty_df(INDEX_CONSTITUENT_COLUMNS)
        code_col = "品种代码" if "品种代码" in df.columns else df.columns[0]
        name_col = "品种名称" if "品种名称" in df.columns else df.columns[1]
        out = pd.DataFrame(
            {
                "code": df[code_col].astype(str).map(_pure_code),
                "name": df[name_col].astype(str),
                "index_code": _pure_code(index_code),
                "weight": pd.to_numeric(df.get("权重"), errors="coerce") if "权重" in df.columns else pd.NA,
            }
        )
        return out.drop_duplicates("code").reset_index(drop=True)

    @staticmethod
    def get_dividend_history(symbol: str, years: int = 5) -> pd.DataFrame:
        import akshare as ak

        code = _pure_code(symbol)
        cutoff = _years_cutoff(years)
        df = ak.stock_history_dividend_detail(symbol=code, indicator="分红")
        if df is None or df.empty:
            return _empty_df(DIVIDEND_COLUMNS)
        out = pd.DataFrame(
            {
                "code": code,
                "name": pd.NA,
                "report_period": pd.NA,
                "cash_div_per_10": pd.to_numeric(df.get("派息"), errors="coerce"),
                "stock_bonus_per_10": pd.to_numeric(df.get("送股"), errors="coerce"),
                "transfer_per_10": pd.to_numeric(df.get("转增"), errors="coerce"),
                "total_shares": pd.NA,
                "ex_date": pd.to_datetime(df.get("除权除息日"), errors="coerce"),
                "record_date": pd.to_datetime(df.get("股权登记日"), errors="coerce"),
                "announce_date": pd.to_datetime(df.get("公告日期"), errors="coerce"),
                "status": df.get("进度"),
            }
        )
        out = out[out["ex_date"].notna() & (out["ex_date"] >= cutoff)]
        return enrich_dividend(out.sort_values("ex_date").reset_index(drop=True))


class TencentProvider:
    name = DataSource.TENCENT

    @staticmethod
    def get_realtime_quotes(codes: list[str]) -> pd.DataFrame:
        if not codes:
            return _empty_df(["code", "name", "price", "change_pct", "pe", "market_cap"])
        tencent_codes = ",".join(_tencent_code(c) for c in codes)
        url = f"https://qt.gtimg.cn/q={tencent_codes}"
        text = requests.get(url, timeout=15).text
        rows = []
        for line in text.strip().split(";"):
            if "~" not in line:
                continue
            parts = line.split("~")
            if len(parts) < 40:
                continue
            rows.append(
                {
                    "code": _pure_code(parts[2]),
                    "name": parts[1],
                    "price": pd.to_numeric(parts[3], errors="coerce"),
                    "change_pct": pd.to_numeric(parts[32], errors="coerce"),
                    "pe": pd.to_numeric(parts[39], errors="coerce"),
                    "market_cap": pd.to_numeric(parts[45], errors="coerce") if len(parts) > 45 else pd.NA,
                }
            )
        return pd.DataFrame(rows)

    @staticmethod
    def get_etf_quotes(codes: list[str]) -> pd.DataFrame:
        quotes = TencentProvider.get_realtime_quotes(codes)
        if quotes.empty:
            return _empty_df(ETF_COLUMNS)
        out = pd.DataFrame(
            {
                "code": quotes["code"],
                "name": quotes["name"],
                "price": quotes["price"],
                "change_pct": quotes["change_pct"],
                "change_amount": pd.NA,
                "volume": pd.NA,
                "turnover": pd.NA,
                "open": pd.NA,
                "high": pd.NA,
                "low": pd.NA,
                "prev_close": pd.NA,
                "amplitude": pd.NA,
                "turnover_rate": pd.NA,
                "volume_ratio": pd.NA,
                "iopv": pd.NA,
                "discount_rate": pd.NA,
                "latest_shares": pd.NA,
                "float_market_cap": pd.NA,
                "market_cap": quotes["market_cap"],
                "market_cap_yi": quotes["market_cap"].map(_to_yi),
                "data_date": pd.Timestamp.today().normalize(),
                "update_time": pd.Timestamp.now(),
            }
        )
        return out.reindex(columns=ETF_COLUMNS)

    @staticmethod
    def get_index_constituents(index_code: str) -> pd.DataFrame:
        # 腾讯不提供指数成分股 API
        return _empty_df(INDEX_CONSTITUENT_COLUMNS)

    @staticmethod
    def get_dividend_history(symbol: str, years: int = 5) -> pd.DataFrame:
        # 腾讯不提供历史分红 API
        return _empty_df(DIVIDEND_COLUMNS)


class TongdaxinProvider:
    name = DataSource.TONGDAXIN

    def __init__(self, host: str = TDX_SERVERS[0][0], port: int = TDX_SERVERS[0][1], block_file: str | None = None):
        self.host = host
        self.port = port
        self.block_file = block_file

    def _connect(self):
        from pytdx.hq import TdxHq_API

        api = TdxHq_API()
        for host, port in TDX_SERVERS:
            try:
                if api.connect(host, port):
                    return api
            except Exception:
                continue
        raise ConnectionError("无法连接通达信行情服务器")

    def get_dividend_history(self, symbol: str, years: int = 5) -> pd.DataFrame:
        from pytdx.hq import TdxHq_API

        code = _pure_code(symbol)
        cutoff = _years_cutoff(years)
        api = TdxHq_API()
        try:
            if not api.connect(self.host, self.port):
                if not api.connect(TDX_SERVERS[0][0], TDX_SERVERS[0][1]):
                    return _empty_df(DIVIDEND_COLUMNS)
            raw = api.to_df(api.get_xdxr_info(_tdx_market(code), code))
        finally:
            api.disconnect()

        if raw is None or raw.empty:
            return _empty_df(DIVIDEND_COLUMNS)

        raw["ex_date"] = pd.to_datetime(raw[["year", "month", "day"]])
        # category=1 表示除权除息（含现金分红）
        mask = (raw["ex_date"] >= cutoff) & (raw.get("category", 1) == 1)
        filtered = raw.loc[mask].copy()
        if filtered.empty:
            return _empty_df(DIVIDEND_COLUMNS)

        out = pd.DataFrame(
            {
                "code": code,
                "name": pd.NA,
                "report_period": pd.NA,
                "cash_div_per_10": pd.to_numeric(filtered.get("fenhong"), errors="coerce") * 10,
                "stock_bonus_per_10": pd.to_numeric(filtered.get("songzhuangu"), errors="coerce"),
                "transfer_per_10": pd.NA,
                "total_shares": pd.to_numeric(filtered.get("houzongguben"), errors="coerce"),
                "ex_date": filtered["ex_date"],
                "record_date": pd.NaT,
                "announce_date": pd.NaT,
                "status": "除权除息",
            }
        )
        return enrich_dividend(out.sort_values("ex_date").reset_index(drop=True))

    def get_index_constituents(self, index_code: str) -> pd.DataFrame:
        if not self.block_file:
            return _empty_df(INDEX_CONSTITUENT_COLUMNS)
        try:
            from pytdx.reader import BlockReader

            df = BlockReader().get_df(self.block_file)
        except Exception as exc:
            logger.debug("BlockReader failed: %s", exc)
            return _empty_df(INDEX_CONSTITUENT_COLUMNS)
        if df is None or df.empty:
            return _empty_df(INDEX_CONSTITUENT_COLUMNS)
        code_col = df.columns[0]
        out = pd.DataFrame(
            {
                "code": df[code_col].astype(str).map(_pure_code),
                "name": pd.NA,
                "index_code": _pure_code(index_code),
                "weight": pd.NA,
            }
        )
        return out.drop_duplicates("code").reset_index(drop=True)


# ---------------------------------------------------------------------------
# 统一客户端（多源 fallback）
# ---------------------------------------------------------------------------


class FinanceTools:
    """统一金融数据查询入口，自动在多数据源间 fallback。"""

    def __init__(
        self,
        tdx_host: str = TDX_SERVERS[0][0],
        tdx_port: int = TDX_SERVERS[0][1],
        tdx_block_file: str | None = None,
        request_interval: float = 0.3,
        index_source_order: list[DataSource] | None = None,
        dividend_source_order: list[DataSource] | None = None,
    ):
        self.request_interval = request_interval
        self.tdx = TongdaxinProvider(host=tdx_host, port=tdx_port, block_file=tdx_block_file)

        self._index_fetchers: dict[DataSource, Callable[[str], pd.DataFrame]] = {
            DataSource.EASTMONEY: EastMoneyProvider.get_index_constituents,
            DataSource.SINA: SinaProvider.get_index_constituents,
            DataSource.TENCENT: TencentProvider.get_index_constituents,
            DataSource.TONGDAXIN: self.tdx.get_index_constituents,
        }
        self._dividend_fetchers: dict[DataSource, Callable[[str, int], pd.DataFrame]] = {
            DataSource.EASTMONEY: EastMoneyProvider.get_dividend_history,
            DataSource.SINA: SinaProvider.get_dividend_history,
            DataSource.TONGDAXIN: self.tdx.get_dividend_history,
            DataSource.TENCENT: lambda s, y: TencentProvider.get_dividend_history(s, y),
        }

        self.index_source_order = index_source_order or [
            DataSource.EASTMONEY,
            DataSource.SINA,
            DataSource.TONGDAXIN,
            DataSource.TENCENT,
        ]
        self.dividend_source_order = dividend_source_order or [
            DataSource.EASTMONEY,
            DataSource.SINA,
            DataSource.TONGDAXIN,
            DataSource.TENCENT,
        ]
        self._etf_fetchers: dict[DataSource, Callable[[], pd.DataFrame]] = {
            DataSource.EASTMONEY: EastMoneyProvider.get_etf_list,
        }
        self.etf_source_order = [DataSource.EASTMONEY, DataSource.TENCENT]

    def _try_sources(
        self,
        query_type: str,
        order: list[DataSource],
        fetchers: dict[DataSource, Callable[..., pd.DataFrame]],
        *args: Any,
        min_rows: int = 1,
    ) -> QueryResult:
        attempts: list[AttemptRecord] = []
        for source in order:
            fetcher = fetchers.get(source)
            if fetcher is None:
                attempts.append(AttemptRecord(source, False, "未注册 fetcher"))
                continue
            try:
                time.sleep(self.request_interval)
                df = fetcher(*args)
                if df is not None and len(df) >= min_rows:
                    attempts.append(AttemptRecord(source, True, f"返回 {len(df)} 行"))
                    logger.info("[%s] %s 成功，来源=%s，行数=%d", query_type, args, source.value, len(df))
                    return QueryResult(data=df, source=source, query_type=query_type, attempts=attempts)
                msg = "返回空数据" if df is None or df.empty else f"仅 {len(df)} 行，不足 {min_rows}"
                attempts.append(AttemptRecord(source, False, msg))
                logger.warning("[%s] %s 来源=%s: %s", query_type, args, source.value, msg)
            except Exception as exc:
                attempts.append(AttemptRecord(source, False, str(exc)))
                logger.warning("[%s] 来源=%s 失败: %s", query_type, source.value, exc)
        return QueryResult(data=_empty_df([]), source=None, query_type=query_type, attempts=attempts)

    def get_index_constituents(self, index_code: str) -> QueryResult:
        """获取指数最新成分股。index_code 示例: 399324（深证红利）"""
        result = self._try_sources(
            "index_constituents",
            self.index_source_order,
            self._index_fetchers,
            index_code,
            min_rows=1,
        )
        if result.ok and list(result.data.columns) != INDEX_CONSTITUENT_COLUMNS:
            result.data = result.data.reindex(columns=INDEX_CONSTITUENT_COLUMNS)
        elif result.ok:
            result.data = result.data[INDEX_CONSTITUENT_COLUMNS]
        return result

    def get_dividend_history(self, symbol: str, years: int = 5) -> QueryResult:
        """获取指定股票近 N 年分红记录。symbol 示例: 000858（五粮液）"""
        result = self._try_sources(
            "dividend_history",
            self.dividend_source_order,
            self._dividend_fetchers,
            symbol,
            years,
            min_rows=1,
        )
        if result.ok:
            result.data = enrich_dividend(result.data.reindex(columns=DIVIDEND_COLUMNS))
        return result

    def get_dividend_annual_summary(self, symbol: str, years: int = 5) -> tuple[QueryResult, pd.DataFrame]:
        """获取分红明细 + 按年度汇总（含每年现金分红总额）。"""
        detail = self.get_dividend_history(symbol, years=years)
        annual = summarize_dividend_by_year(detail.data if detail.ok else _empty_df(DIVIDEND_COLUMNS))
        return detail, annual

    def get_etf_list(
        self,
        codes: list[str] | None = None,
        name_keyword: str | None = None,
    ) -> QueryResult:
        """
        获取 ETF 列表或指定 ETF 行情。
        codes=None 表示全部 ETF；codes=['510300'] 表示指定 ETF。
        """
        attempts: list[AttemptRecord] = []
        all_etf = pd.DataFrame()
        source: Optional[DataSource] = None

        for src in self.etf_source_order:
            try:
                time.sleep(self.request_interval)
                if src == DataSource.EASTMONEY:
                    all_etf = EastMoneyProvider.get_etf_list()
                elif src == DataSource.TENCENT and codes:
                    all_etf = TencentProvider.get_etf_quotes(codes)
                else:
                    continue
                if not all_etf.empty:
                    source = src
                    attempts.append(AttemptRecord(src, True, f"返回 {len(all_etf)} 行"))
                    break
                attempts.append(AttemptRecord(src, False, "返回空"))
            except Exception as exc:
                attempts.append(AttemptRecord(src, False, str(exc)))

        if all_etf.empty:
            return QueryResult(_empty_df(ETF_COLUMNS), None, "etf_list", attempts)

        result_df = all_etf.copy()
        if codes:
            pure_codes = {_pure_code(c) for c in codes}
            result_df = result_df[result_df["code"].isin(pure_codes)]
        if name_keyword:
            result_df = result_df[result_df["name"].astype(str).str.contains(name_keyword, case=False, na=False)]

        if result_df.empty and codes:
            # 指定代码但未命中全量列表，尝试腾讯补行情
            try:
                time.sleep(self.request_interval)
                tencent_df = TencentProvider.get_etf_quotes(list(codes))
                if not tencent_df.empty:
                    source = DataSource.TENCENT
                    attempts.append(AttemptRecord(DataSource.TENCENT, True, f"补查返回 {len(tencent_df)} 行"))
                    result_df = tencent_df
            except Exception as exc:
                attempts.append(AttemptRecord(DataSource.TENCENT, False, str(exc)))

        result_df = result_df.reindex(columns=ETF_COLUMNS).reset_index(drop=True)
        if result_df.empty:
            return QueryResult(_empty_df(ETF_COLUMNS), None, "etf_list", attempts)
        return QueryResult(result_df, source, "etf_list", attempts)

    def get_realtime_quotes(self, codes: list[str]) -> QueryResult:
        """获取实时行情，优先腾讯，失败则尝试东财 akshare。"""
        attempts: list[AttemptRecord] = []
        pure_codes = [_pure_code(c) for c in codes]

        try:
            time.sleep(self.request_interval)
            df = TencentProvider.get_realtime_quotes(pure_codes)
            if not df.empty:
                attempts.append(AttemptRecord(DataSource.TENCENT, True, f"返回 {len(df)} 行"))
                return QueryResult(df, DataSource.TENCENT, "realtime_quotes", attempts)
            attempts.append(AttemptRecord(DataSource.TENCENT, False, "返回空"))
        except Exception as exc:
            attempts.append(AttemptRecord(DataSource.TENCENT, False, str(exc)))

        try:
            import akshare as ak

            time.sleep(self.request_interval)
            spot_fn = getattr(ak, "stock_zh_a_spot_em", None)
            if spot_fn:
                all_spot = spot_fn()
                df = all_spot[all_spot["代码"].isin(pure_codes)][["代码", "名称", "最新价", "涨跌幅", "市盈率-动态", "总市值"]]
                df = df.rename(
                    columns={
                        "代码": "code",
                        "名称": "name",
                        "最新价": "price",
                        "涨跌幅": "change_pct",
                        "市盈率-动态": "pe",
                        "总市值": "market_cap",
                    }
                )
                if not df.empty:
                    attempts.append(AttemptRecord(DataSource.EASTMONEY, True, f"返回 {len(df)} 行"))
                    return QueryResult(df.reset_index(drop=True), DataSource.EASTMONEY, "realtime_quotes", attempts)
            attempts.append(AttemptRecord(DataSource.EASTMONEY, False, "未找到目标股票"))
        except Exception as exc:
            attempts.append(AttemptRecord(DataSource.EASTMONEY, False, str(exc)))

        return QueryResult(_empty_df([]), None, "realtime_quotes", attempts)

    def screen_index_dividends(
        self,
        index_code: str,
        years: int = 5,
        min_dividend_times: int = 1,
        limit: int = 0,
    ) -> tuple[QueryResult, pd.DataFrame]:
        """
        获取指数成分股，并批量拉取各成分股近 N 年分红，返回 (成分股结果, 分红汇总表)。
        limit=0 表示处理全部成分股。
        """
        cons_result = self.get_index_constituents(index_code)
        if not cons_result.ok:
            return cons_result, _empty_df(DIVIDEND_COLUMNS + ["dividend_count"])

        codes = cons_result.data["code"].tolist()
        if limit > 0:
            codes = codes[:limit]

        all_rows: list[pd.DataFrame] = []
        total = len(codes)
        for i, code in enumerate(codes, 1):
            logger.info("批量分红进度 %d/%d: %s", i, total, code)
            div_result = self.get_dividend_history(code, years=years)
            if div_result.ok:
                chunk = div_result.data.copy()
                chunk["data_source"] = div_result.source.value if div_result.source else ""
                all_rows.append(chunk)
            time.sleep(self.request_interval)

        if not all_rows:
            summary = _empty_df(DIVIDEND_COLUMNS + ["dividend_count"])
            return cons_result, summary

        merged = pd.concat(all_rows, ignore_index=True)
        merged = enrich_dividend(merged)
        counts = merged.groupby("code").size().reset_index(name="dividend_count")
        counts = counts[counts["dividend_count"] >= min_dividend_times]
        summary = merged.merge(counts[["code", "dividend_count"]], on="code", how="inner")
        summary = summary.merge(cons_result.data[["code", "name"]], on="code", how="left", suffixes=("", "_idx"))
        summary["name"] = summary["name"].fillna(summary.get("name_idx"))
        if "name_idx" in summary.columns:
            summary = summary.drop(columns=["name_idx"])
        return cons_result, summary.sort_values(["code", "ex_date"]).reset_index(drop=True)


# ---------------------------------------------------------------------------
# CLI 演示
# ---------------------------------------------------------------------------


def _print_attempts(result: QueryResult) -> None:
    print(f"\n--- 查询类型: {result.query_type} | 成功来源: {result.source.value if result.source else '无'} ---")
    for att in result.attempts:
        mark = "OK" if att.success else "FAIL"
        print(f"  [{mark}] {att.source.value:12s} {att.message}")


def _format_df(df: pd.DataFrame, max_rows: int = 20) -> str:
    if df.empty:
        return "(空)"
    show = df.head(max_rows)
    with pd.option_context("display.max_columns", None, "display.width", 200):
        return show.to_string(index=False)


def main() -> None:
    parser = argparse.ArgumentParser(description="多数据源金融数据统一查询工具")
    parser.add_argument("--index", default="399324", help="指数代码，默认 399324 深证红利")
    parser.add_argument("--symbol", default="000858", help="股票代码，默认 000858 五粮液")
    parser.add_argument("--years", type=int, default=5, help="分红查询年数，默认 5")
    parser.add_argument("--tdx-block", default=None, help="通达信本地板块文件路径（可选）")
    parser.add_argument("--export-dir", default=".", help="CSV/Excel 导出目录")
    parser.add_argument(
        "--export-file",
        default=None,
        help="指定导出文件路径，扩展名 .csv 或 .xlsx 自动识别",
    )
    parser.add_argument(
        "--etf",
        default=None,
        help="ETF 查询：all=全部，或逗号分隔代码如 510300,159915",
    )
    parser.add_argument(
        "--etf-name",
        default=None,
        help="ETF 名称关键词过滤，如 红利、300",
    )
    parser.add_argument(
        "--batch",
        action="store_true",
        help="批量拉取指数全部成分股分红（较慢，默认跳过）",
    )
    parser.add_argument(
        "--batch-limit",
        type=int,
        default=0,
        help="批量分红最多处理 N 只成分股，0 表示全部",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="运行完整演示（指数/分红/行情），默认仅执行 --etf 或 --symbol 相关查询",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(message)s",
    )

    client = FinanceTools(tdx_block_file=args.tdx_block)
    export_dir = args.export_dir.rstrip("/")
    demo_mode = args.demo or (args.etf is None and args.export_file is None)

    # ---------------- ETF 查询 ----------------
    if args.etf is not None:
        print("=" * 60)
        print("ETF 查询")
        print("=" * 60)
        codes = None if args.etf.lower() == "all" else [c.strip() for c in args.etf.split(",") if c.strip()]
        etf_result = client.get_etf_list(codes=codes, name_keyword=args.etf_name)
        _print_attempts(etf_result)
        print(_format_df(etf_result.data, max_rows=30))
        print(f"ETF 数量: {len(etf_result.data)}")
        if etf_result.ok:
            if args.export_file:
                path = export_dataframe(etf_result.data, args.export_file, sheet_name="etf")
            else:
                suffix = "all" if codes is None else "_".join(codes[:3])
                path = f"{export_dir}/etf_{suffix}.csv"
                path = export_dataframe(etf_result.data, path, sheet_name="etf")
            print(f"已导出: {path}")
        print("\n完成。")
        if not demo_mode:
            return

    # ---------------- 单股分红（含年度汇总，指定 export-file 时独立运行） ----------------
    if args.export_file and not demo_mode and args.etf is None:
        print("=" * 60)
        print("分红查询")
        print("=" * 60)
        print(f"\n获取 {args.symbol} 近 {args.years} 年分红 ...")
        div, div_annual = client.get_dividend_annual_summary(args.symbol, years=args.years)
        _print_attempts(div)
        print("\n分红明细:")
        print(_format_df(div.data))
        print("\n按年度汇总（含现金分红总额）:")
        print(_format_df(div_annual))
        if div.ok:
            path_detail = export_dataframe(div.data, args.export_file, sheet_name="dividend_detail")
            stem = args.export_file.rsplit(".", 1)[0]
            ext = args.export_file.rsplit(".", 1)[1] if "." in args.export_file else "csv"
            path_annual = export_dataframe(div_annual, f"{stem}_annual.{ext}", sheet_name="dividend_annual")
            print(f"\n已导出明细: {path_detail}")
            print(f"已导出年度汇总: {path_annual}")
        print("\n完成。")
        return

    if not demo_mode:
        return

    print("=" * 60)
    print("finance_tools 演示")
    print("=" * 60)

    # 1. 指数成分股
    print(f"\n[1] 获取指数 {args.index} 成分股 ...")
    cons = client.get_index_constituents(args.index)
    _print_attempts(cons)
    print(_format_df(cons.data))
    print(f"成分股数量: {len(cons.data)}")

    # 2. 单股分红
    print(f"\n[2] 获取 {args.symbol} 近 {args.years} 年分红 ...")
    div, div_annual = client.get_dividend_annual_summary(args.symbol, years=args.years)
    _print_attempts(div)
    print("\n分红明细:")
    print(_format_df(div.data))
    print("\n按年度汇总:")
    print(_format_df(div_annual))

    # 3. 实时行情（取前 3 只成分股 + 目标股）
    sample_codes = [args.symbol]
    if cons.ok:
        sample_codes = list(dict.fromkeys([args.symbol] + cons.data["code"].head(3).tolist()))
    print(f"\n[3] 获取实时行情 {sample_codes} ...")
    quotes = client.get_realtime_quotes(sample_codes)
    _print_attempts(quotes)
    print(_format_df(quotes.data))

    # 4. 批量：成分股 + 分红筛选（可选）
    div_summary = pd.DataFrame()
    if args.batch:
        print(f"\n[4] 批量获取指数成分股近 {args.years} 年分红 ...")
        cons2, div_summary = client.screen_index_dividends(
            args.index, years=args.years, limit=args.batch_limit
        )
        print(f"成分股来源: {cons2.source.value if cons2.source else '无'}，共 {len(cons2.data)} 只")
        print(f"有分红记录的条目: {len(div_summary)}")
        if not div_summary.empty:
            stat = (
                div_summary.groupby("code")
                .agg(name=("name", "first"), times=("ex_date", "count"), total_cash=("cash_div_per_10", "sum"))
                .sort_values("total_cash", ascending=False)
            )
            print("\n分红次数 Top 10（按累计每10股派息）:")
            print(stat.head(10).to_string())
    else:
        print("\n[4] 跳过批量分红（加 --batch 启用，--batch-limit 5 可限制数量）")

    # 5. ETF 示例（演示模式）
    if args.etf is None:
        print("\n[5] 获取 ETF 示例 510300,159915 ...")
        etf_demo = client.get_etf_list(codes=["510300", "159915"])
        _print_attempts(etf_demo)
        print(_format_df(etf_demo.data))

    # 导出
    if cons.ok:
        path = export_dataframe(cons.data, f"{export_dir}/index_{args.index}_constituents.csv")
        print(f"\n已导出: {path}")
    if div.ok:
        path = export_dataframe(div.data, f"{export_dir}/stock_{args.symbol}_dividend_{args.years}y.csv")
        print(f"已导出: {path}")
        path = export_dataframe(div_annual, f"{export_dir}/stock_{args.symbol}_dividend_{args.years}y_annual.csv")
        print(f"已导出: {path}")
    if not div_summary.empty:
        path = export_dataframe(div_summary, f"{export_dir}/index_{args.index}_dividend_{args.years}y.csv")
        print(f"已导出: {path}")
        batch_annual = summarize_dividend_by_year(div_summary)
        if not batch_annual.empty:
            path = export_dataframe(
                batch_annual, f"{export_dir}/index_{args.index}_dividend_{args.years}y_annual.csv"
            )
            print(f"已导出: {path}")

    print("\n完成。")


if __name__ == "__main__":
    main()
