from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
from fastapi import FastAPI, HTTPException, Query

THETA_BASE = "http://127.0.0.1:25503"
DATA_DIR = Path(__file__).parent / "data"
TIMEOUT = httpx.Timeout(30.0)

app = FastAPI(title="Market Data Wrapper")


def _validate_date(value: str, field: str) -> str:
    if len(value) != 8 or not value.isdigit():
        raise HTTPException(status_code=400, detail=f"{field} must be 8-digit YYYYMMDD")
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{field}={value!r} is not a valid date")
    return value


def _validate_range(start: str, end: str) -> tuple[str, str]:
    s = _validate_date(start, "start_date")
    e = _validate_date(end, "end_date")
    if s > e:
        raise HTTPException(status_code=400, detail="start_date must be <= end_date")
    return s, e


async def _fetch_all_pages(
    client: httpx.AsyncClient, url: str, params: dict[str, Any]
) -> tuple[list[str], list[list[Any]]]:
    """Walk header.next_page until exhausted; return merged (columns, rows)."""
    columns: list[str] = []
    rows: list[list[Any]] = []
    next_url: str | None = None

    while True:
        try:
            resp = (
                await client.get(next_url)
                if next_url is not None
                else await client.get(url, params=params)
            )
        except httpx.RequestError as exc:
            raise HTTPException(status_code=502, detail=f"Upstream request failed: {exc}")

        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail=resp.text)
        try:
            payload = resp.json()
        except ValueError:
            raise HTTPException(status_code=502, detail="Upstream returned non-JSON body")

        header = payload.get("header") or {}
        if not columns:
            columns = list(header.get("format") or [])
        rows.extend(payload.get("response") or [])

        np = header.get("next_page")
        if not np or np == "null":
            break
        next_url = np

    return columns, rows


def _persist(stem: str, columns: list[str], rows: list[list[Any]], save_parquet: bool) -> dict[str, str]:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    json_path = DATA_DIR / f"{stem}.json"
    csv_path = DATA_DIR / f"{stem}.csv"

    json_path.write_text(json.dumps({"format": columns, "response": rows}, indent=2))
    with csv_path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)

    files = {"json": str(json_path), "csv": str(csv_path)}
    if save_parquet:
        parquet_path = DATA_DIR / f"{stem}.parquet"
        pd.DataFrame(rows, columns=columns).to_parquet(parquet_path, index=False)
        files["parquet"] = str(parquet_path)
    return files


async def _proxy(
    upstream_path: str,
    upstream_params: dict[str, Any],
    file_stem: str,
    save_parquet: bool,
) -> dict[str, Any]:
    params = {**upstream_params, "format": "json"}
    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        columns, rows = await _fetch_all_pages(client, f"{THETA_BASE}{upstream_path}", params)

    files = _persist(file_stem, columns, rows, save_parquet)
    return {
        "columns": columns,
        "row_count": len(rows),
        "records": [dict(zip(columns, row)) for row in rows],
        "files": files,
    }


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/stock/history/eod")
async def stock_history_eod(
    root: str = Query(..., min_length=1, max_length=10),
    start_date: str = Query(...),
    end_date: str = Query(...),
    save_parquet: bool = Query(False),
):
    root = root.upper()
    start_date, end_date = _validate_range(start_date, end_date)
    result = await _proxy(
        "/v3/stock/history/eod",
        {"root": root, "start_date": start_date, "end_date": end_date},
        f"{root}_eod_{start_date}_{end_date}",
        save_parquet,
    )
    return {"root": root, "start_date": start_date, "end_date": end_date, **result}


@app.get("/stock/history/ohlc")
async def stock_history_ohlc(
    root: str = Query(..., min_length=1, max_length=10),
    start_date: str = Query(...),
    end_date: str = Query(...),
    ivl: int = Query(..., ge=1, description="Bar interval in ms (e.g. 60000 = 1-min)"),
    save_parquet: bool = Query(False),
):
    root = root.upper()
    start_date, end_date = _validate_range(start_date, end_date)
    result = await _proxy(
        "/v3/stock/history/ohlc",
        {"root": root, "start_date": start_date, "end_date": end_date, "ivl": ivl},
        f"{root}_ohlc_{ivl}ms_{start_date}_{end_date}",
        save_parquet,
    )
    return {"root": root, "start_date": start_date, "end_date": end_date, "ivl": ivl, **result}


@app.get("/stock/snapshot/quote")
async def stock_snapshot_quote(
    root: str = Query(..., min_length=1, max_length=10),
    save_parquet: bool = Query(False),
):
    root = root.upper()
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    result = await _proxy(
        "/v3/stock/snapshot/quote",
        {"root": root},
        f"{root}_quote_snapshot_{ts}",
        save_parquet,
    )
    return {"root": root, **result}


@app.get("/option/chain")
async def option_chain(
    root: str = Query(..., min_length=1, max_length=10),
    exp: str | None = Query(None, description="Optional expiration YYYYMMDD"),
    save_parquet: bool = Query(False),
):
    root = root.upper()
    params: dict[str, Any] = {"root": root}
    if exp is not None:
        params["exp"] = _validate_date(exp, "exp")
    stem = f"{root}_chain" + (f"_{params['exp']}" if "exp" in params else "")
    result = await _proxy("/v3/option/list/contracts", params, stem, save_parquet)
    return {"root": root, "exp": params.get("exp"), **result}
