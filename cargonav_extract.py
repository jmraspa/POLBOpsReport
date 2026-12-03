#!/usr/bin/env python3
"""Daily CargoNav API extractor.

Fetches public CargoNav chart endpoints, normalizes them into a common long-form
CSV, and performs an idempotent upsert using record_key. The result can be
committed back to GitHub or uploaded to SharePoint by a separate workflow step.
"""
from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import requests

BASE_URL = os.getenv("CARGONAV_BASE_URL", "https://core-api.port-scih.com")
OUTPUT_FILE = Path(os.getenv("OUTPUT_FILE", "data/cargonav_daily.csv"))
TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))
MAX_RETRIES = int(os.getenv("HTTP_MAX_RETRIES", "3"))

ENDPOINTS = {
    "average_terminal_gate_turn_time": "/v1/charts/average-terminal-gate-turn-time",
    "container_inventory": "/v2/charts/container-inventory",
    "container_vessel_arrivals": "/v1/charts/container-vessel-arrivals",
    "dwell_by_day": "/v2/charts/dwell-by-day",
    "import_dwell": "/v2/charts/import-dwell",
    "operating_capacity": "/v1/charts/operating-capacity",
    "projected_weekly_teus_by_mode": "/v1/charts/projected-weekly-teus-by-mode",
    "projected_weekly_teu_volume": "/v1/charts/projected-weekly-teu-volume",
    "projected_weekly_vessel_calls": "/v1/charts/projected-weekly-vessel-calls",
    "terminal_flow_truck_activity": "/v2/charts/terminal-flow-truck-activity",
    "vessels_at_berth": "/v1/charts/vessels-at-berth",
}

FIELDS = [
    "record_key", "dataset", "record_date", "snapshot_date", "snapshot_timestamp_utc",
    "entity", "category", "metric", "value", "unit", "source_last_refresh_utc",
    "source_url", "attributes_json"
]


def iso_date(value: Any) -> str:
    if value is None or value == "": return ""
    return str(value)[:10]


def as_num(value: Any) -> Any:
    if value is None or value == "": return ""
    if isinstance(value, (int, float)): return value
    s=str(value).strip().replace(",", "")
    try: return int(s)
    except ValueError:
        try: return float(s)
        except ValueError: return s


def row(dataset: str, record_date: Any, metric: str, value: Any, *, entity="", category="",
        unit="count", refresh="", attrs=None, source_url="") -> dict[str, Any]:
    return {
        "dataset": dataset, "record_date": iso_date(record_date), "entity": entity,
        "category": category, "metric": metric, "value": as_num(value), "unit": unit,
        "source_last_refresh_utc": refresh or "", "source_url": source_url,
        "attributes_json": json.dumps(attrs or {}, sort_keys=True, separators=(",", ":")),
    }


def parallel_series(dataset, dates, payload, series, source_url):
    lengths={len(dates), *(len(payload[k]) for k in series)}
    if len(lengths) != 1: raise ValueError(f"Array length mismatch in {dataset}: {lengths}")
    out=[]
    for i, d in enumerate(dates):
        for key, meta in series.items():
            metric, category, unit = meta
            out.append(row(dataset, d, metric, payload[key][i], category=category, unit=unit, source_url=source_url))
    return out


def normalize(name: str, p: Any, url: str) -> list[dict[str, Any]]:
    if name == "average_terminal_gate_turn_time":
        d=p["date"]; out=[]
        for x in p["averageTerminalGateTurnTimes"]:
            out += [row(name,d,"gate_turn_time",x["dayMinutes"],entity=x["location"],category="day",unit="minutes",source_url=url),
                    row(name,d,"gate_turn_time",x["nightMinutes"],entity=x["location"],category="night",unit="minutes",source_url=url)]
        return out
    if name == "container_inventory":
        return parallel_series(name,p["labels"],p,{"importData":("container_inventory","import","containers"),"exportData":("container_inventory","export","containers"),"emptyData":("container_inventory","empty","containers")},url)
    if name == "dwell_by_day":
        return parallel_series(name,p["labels"],p,{"dwell0To3":("container_dwell","0-3 days","containers"),"dwell4To8":("container_dwell","4-8 days","containers"),"dwell9To12":("container_dwell","9-12 days","containers"),"dwell13To999":("container_dwell","13+ days","containers")},url)
    if name == "import_dwell":
        return parallel_series(name,p["dates"],p,{"local9":("import_dwell_9_plus","local","containers"),"ipi9":("import_dwell_9_plus","IPI","containers")},url)
    if name == "terminal_flow_truck_activity":
        return parallel_series(name,p["flowDate"],p,{"loadedIn":("truck_activity","loaded_in","moves"),"loadedOut":("truck_activity","loaded_out","moves"),"emptyIn":("truck_activity","empty_in","moves"),"emptyOut":("truck_activity","empty_out","moves")},url)
    if name == "projected_weekly_teu_volume":
        return parallel_series(name,p["dates"],p,{"importLoaded":("projected_weekly_teu","import_loaded","TEU"),"exportLoaded":("projected_weekly_teu","export_loaded","TEU"),"empties":("projected_weekly_teu","empty","TEU")},url)
    if name == "projected_weekly_teus_by_mode":
        keys=["dw_year","dw_week","dw_date","imp_local","imp_ondock","imp_offdock","exp_local","exp_ondock","exp_offdock"]
        lengths={len(p[k]) for k in keys}
        if len(lengths)!=1: raise ValueError(f"Array length mismatch in {name}: {lengths}")
        out=[]
        for i,d in enumerate(p["dw_date"]):
            attrs={"dw_year":p["dw_year"][i],"dw_week":p["dw_week"][i]}
            for k,cat in [("imp_local","import_local"),("imp_ondock","import_ondock"),("imp_offdock","import_offdock"),("exp_local","export_local"),("exp_ondock","export_ondock"),("exp_offdock","export_offdock")]:
                out.append(row(name,d,"projected_weekly_teu_by_mode",p[k][i],category=cat,unit="TEU",attrs=attrs,source_url=url))
        return out
    if name == "projected_weekly_vessel_calls":
        return [row(name,x["date"],"projected_vessel_calls",x["vessel_calls"],unit="vessel_calls",
                    attrs={k:v for k,v in x.items() if k not in ("date","vessel_calls")},source_url=url) for x in p]
    if name == "operating_capacity":
        out=[]
        for x in p:
            out += [row(name,x["date"],"operating_capacity",x["totalContainerSlots"],category="slots",unit="container_slots",source_url=url),
                    row(name,x["date"],"operating_capacity",x["totalContainers"],category="containers",unit="containers",source_url=url)]
        return out
    if name == "container_vessel_arrivals":
        return [row(name,x["eta"],"scheduled_vessel_arrival",1,entity=x["vessel_name"],category=x["terminal"],unit="arrival",
                    refresh=x.get("latest_refresh",""),attrs={"eta_utc":x["eta"],"vessel_teu":x.get("TEU")},source_url=url) for x in p]
    if name == "vessels_at_berth":
        return [row(name,x["arrival_date"],"vessel_at_berth",1,entity=x["vessel_name"],category=x["location"],unit="vessel",
                    refresh=x.get("latest_refresh",""),attrs={"arrival_date_utc":x["arrival_date"],"vessel_teu":x.get("vessel_teu")},source_url=url) for x in p["data"]]
    raise KeyError(name)


def record_key(r: dict[str, Any]) -> str:
    # Business grain excludes extraction timestamp. Reruns and overlapping API windows upsert.
    identity = "|".join(str(r.get(k,"")) for k in
        ("dataset","record_date","entity","category","metric","attributes_json"))
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def fetch(session: requests.Session, url: str) -> Any:
    last=None
    for attempt in range(1, MAX_RETRIES+1):
        try:
            resp=session.get(url,timeout=TIMEOUT_SECONDS)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            last=exc
            if attempt < MAX_RETRIES: time.sleep(2**(attempt-1))
    raise RuntimeError(f"Failed after {MAX_RETRIES} attempts: {url}: {last}")


def read_existing(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists(): return {}
    with path.open("r",encoding="utf-8-sig",newline="") as f:
        return {r["record_key"]:r for r in csv.DictReader(f) if r.get("record_key")}


def main() -> int:
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    now=datetime.now(timezone.utc); snapshot_date=now.date().isoformat(); timestamp=now.isoformat()
    session=requests.Session(); session.headers.update({"Accept":"application/json","User-Agent":"SCAG-CargoNav-Daily-Extractor/1.0"})
    incoming=[]; failures=[]
    for name,path in ENDPOINTS.items():
        url=f"{BASE_URL}{path}"
        try:
            payload=fetch(session,url); rows=normalize(name,payload,url)
            for r in rows:
                r["snapshot_date"]=snapshot_date; r["snapshot_timestamp_utc"]=timestamp; r["record_key"]=record_key(r)
            incoming.extend(rows); logging.info("%s: %d normalized rows",name,len(rows))
        except Exception as exc:
            logging.exception("Endpoint failed: %s",name); failures.append(f"{name}: {exc}")
    if failures: raise RuntimeError("One or more endpoints failed; output was not changed: " + "; ".join(failures))
    existing=read_existing(OUTPUT_FILE)
    # Latest successful observation wins for an identical business-grain record.
    for r in incoming: existing[r["record_key"]]=r
    OUTPUT_FILE.parent.mkdir(parents=True,exist_ok=True)
    temp=OUTPUT_FILE.with_suffix(".tmp")
    with temp.open("w",encoding="utf-8",newline="") as f:
        w=csv.DictWriter(f,fieldnames=FIELDS,extrasaction="ignore"); w.writeheader()
        w.writerows(sorted(existing.values(),key=lambda x:(x.get("record_date",""),x.get("dataset",""),x.get("entity",""),x.get("category",""),x.get("metric",""))))
    temp.replace(OUTPUT_FILE)
    logging.info("Wrote %d deduplicated records to %s (%d fetched this run)",len(existing),OUTPUT_FILE,len(incoming))
    return 0

if __name__ == "__main__":
    try: sys.exit(main())
    except Exception:
        logging.exception("Extraction failed"); sys.exit(1)
