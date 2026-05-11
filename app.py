import csv
import json
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Query

THETA_BASE = "http://127.0.0.1:25503"
DATA_DIR = Path(__file__).parent / "data"

app = FastAPI(title="Market Data Wrapper")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/stock/history/eod")
async def stock_history_eod(
    root: str = Query(..., description="Stock symbol, e.g. SPY"),
    start_date: str = Query(..., description="YYYYMMDD"),
    end_date: str = Query(..., description="YYYYMMDD"),
):
    url = f"{THETA_BASE}/v3/stock/history/eod"
    params = {
        "root": root,
        "start_date": start_date,
        "end_date": end_date,
        "format": "json",
    }

    async with httpx.AsyncClient(timeout=30.0) as client:
        try:
            r = await client.get(url, params=params)
        except httpx.RequestError as exc:
            raise HTTPException(status_code=502, detail=f"Upstream request failed: {exc}")

    if r.status_code != 200:
        raise HTTPException(status_code=r.status_code, detail=r.text)

    try:
        payload = r.json()
    except ValueError:
        raise HTTPException(status_code=502, detail="Upstream returned non-JSON body")

    columns = payload.get("header", {}).get("format", []) or []
    rows = payload.get("response", []) or []
    records = [dict(zip(columns, row)) for row in rows]

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    stem = f"{root}_eod_{start_date}_{end_date}"
    json_path = DATA_DIR / f"{stem}.json"
    csv_path = DATA_DIR / f"{stem}.csv"

    json_path.write_text(json.dumps(payload, indent=2))
    with csv_path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)

    return {
        "root": root,
        "start_date": start_date,
        "end_date": end_date,
        "columns": columns,
        "row_count": len(records),
        "records": records,
        "files": {"json": str(json_path), "csv": str(csv_path)},
    }
