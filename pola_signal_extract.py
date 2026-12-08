#!/usr/bin/env python3
"""Port Optimizer Signal extractor for POLA and comparable Signal POLB turn times.

Request templates reproduce the public dashboard POST bodies captured on
2026-12-07. Date windows are regenerated at run time. The extractor emits the
shared v2 schema and performs no combined-file write unless run directly.
"""
from __future__ import annotations

import copy
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests

from common_schema import make_record, upsert_csv

BASE_URL = os.getenv("POLA_SIGNAL_BASE_URL", "https://signal.portoptimizer.com").rstrip("/")
OUTPUT_FILE = Path(os.getenv("OUTPUT_FILE", "data/port_operations_daily.csv"))
TIMEOUT_SECONDS = int(os.getenv("HTTP_TIMEOUT_SECONDS", "45"))
MAX_RETRIES = int(os.getenv("HTTP_MAX_RETRIES", "3"))
SOURCE_SYSTEM = "Port Optimizer Signal"
USER_AGENT = "SCAG-San-Pedro-Bay-Port-Data/2.0"
LA = ZoneInfo("America/Los_Angeles")

URLS = {
    "import_volumes": "/api/v1/signal/multi/_search?_c=SignalImportVolumes",
    "appointments": "/api/v1/signal/signalAppointment/_search?_c=AppointmentMetricsCall",
    "planned_totals": "/api/v1/signal/signalDashboard/_search?_c=FetchQuickviewDashboardTotalData",
    "berth_metrics": "/api/v1/signal/signalDashboardStd/_search?_c=FetchQuickviewDashboardBerthData",
    "anchorage": "/api/v1/public-search/anchorage?_c=AnchorageTableDataCall",
    "weekly_volumes": "/api/v1/signal/_search?_c=WeeklyVolumesComparison",
    "turn_times_pola": "/api/v1/signal/signalTurnTime/multi/_search?_c=SignalTurnTimesMetricsPOLA",
    "turn_times_polb": "/api/v1/signal/signalTurnTime/multi/_search?_c=SignalTurnTimesMetricsPOLB",
    "terminal_inventory": "/api/v1/signal/signalLoadEmpty/_search?_c=ContainersAtTerminalData",
    "completed_dwell": "/api/v1/signal/signalDaysAfterDischarge/multi/_search?_c=FetchOutgatedContainerMetricsData",
    "container_moves": "/api/v1/signal/signalLoadEmpty/_search?_c=FetchOutgatedContainerMovesData",
}

REQUEST_TEMPLATES = {'import_volumes': {'searchRequests': [{'fromDate': '2026-11-22',
                                        'toDate': '2026-12-27',
                                        'searchParameters': [{'key': 'byDateHistogram',
                                                              'children': [{'key': 'bySum20FtContainers',
                                                                            'children': []},
                                                                           {'key': 'bySum40FtContainers',
                                                                            'children': []},
                                                                           {'key': 'bySum45FtContainers',
                                                                            'children': []},
                                                                           {'key': 'bySumOtherContainers',
                                                                            'children': []},
                                                                           {'key': 'bySumAllContainers',
                                                                            'children': []}],
                                                              'histogramInterval': '1w',
                                                              'timeZone': 'America/Los_Angeles',
                                                              'offset': '-1d',
                                                              'filterByMinCount': 0}]},
                                       {'fromDate': '2025-11-23',
                                        'toDate': '2025-12-28',
                                        'searchParameters': [{'key': 'byDateHistogram',
                                                              'children': [{'key': 'bySumInboundFullContainers',
                                                                            'children': []}],
                                                              'histogramInterval': '1w',
                                                              'timeZone': 'America/Los_Angeles',
                                                              'offset': '-1d',
                                                              'filterByMinCount': 0}]},
                                       {'fromDate': '2026-11-22',
                                        'toDate': '2026-12-27',
                                        'searchParameters': [{'key': 'byDateHistogram',
                                                              'children': [{'key': 'byVesselsCardinality',
                                                                            'children': []}],
                                                              'histogramInterval': '1d',
                                                              'timeZone': 'America/Los_Angeles',
                                                              'offset': '-1d',
                                                              'filterByMinCount': 0}]}]},
 'appointments': {'searchParameters': [{'key': 'byTerminalName',
                                        'children': [{'key': 'byShift',
                                                      'children': [{'key': 'byEstimated', 'children': []},
                                                                   {'key': 'byFulfilled',
                                                                    'children': []}]}]}]},
 'planned_totals': {'searchParameters': [{'key': 'byTotalPlannedContainers', 'children': []},
                                         {'key': 'byTotalPlannedVessels',
                                          'children': [{'key': 'byTotalPlannedContainers', 'children': []}],
                                          'size': 1,
                                          'firstSortPreference': {'orderBy': 'KEY',
                                                                  'orderByDirection': 'DESC'}}]},
 'berth_metrics': {'fromDate': '2026-11-07T18:21:02.596Z',
                   'toDate': '2026-12-08T18:21:02.596Z',
                   'searchParameters': [{'key': 'byVesselsAtBerth',
                                         'children': [],
                                         'size': 500,
                                         'filterByMinCount': 50},
                                        {'key': 'byAverageTimeAtBerth', 'children': []}]},
 'anchorage': {'sourceFields': ['*'],
               'search': [],
               'size': 100,
               'orderBy': 'arrivalDate',
               'orderByDirection': 'ASC'},
 'weekly_volumes': {'fromDate': '2025-09-21T00:00:00',
                    'toDate': '2026-12-12T23:59:59',
                    'searchParameters': [{'key': 'byDateHistogram',
                                          'children': [{'key': 'bySumInboundFullContainers', 'children': []}],
                                          'histogramInterval': '1w',
                                          'timeZone': 'America/Los_Angeles',
                                          'offset': '-1d',
                                          'filterByMinCount': 0}]},
 'turn_times_pola': {'searchRequests': [{'fromDate': '2026-12-01',
                                         'toDate': '2027-01-01',
                                         'searchParameters': [{'key': 'byTerminalName',
                                                               'children': [{'key': 'byShift',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]},
                                                                            {'key': 'byFullDay',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]}],
                                                               'firstSortPreference': {'orderBy': 'KEY',
                                                                                       'orderByDirection': 'ASC'},
                                                               'filters': [{'filterKey': 'terminalName',
                                                                            'filterValues': ['APMT',
                                                                                             'ETS',
                                                                                             'EverportTS',
                                                                                             'Everport',
                                                                                             'FMS',
                                                                                             'TRPC',
                                                                                             'TraPac',
                                                                                             'Trapac',
                                                                                             'WBCT',
                                                                                             'YTI']}]}]},
                                        {'fromDate': '2026-12-01',
                                         'toDate': '2027-01-01',
                                         'searchParameters': [{'key': 'byConstant',
                                                               'children': [{'key': 'byFullDay',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]},
                                                                            {'key': 'byShift',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]}],
                                                               'filters': [{'filterKey': 'terminalName',
                                                                            'filterValues': ['APMT',
                                                                                             'ETS',
                                                                                             'EverportTS',
                                                                                             'Everport',
                                                                                             'FMS',
                                                                                             'TRPC',
                                                                                             'TraPac',
                                                                                             'Trapac',
                                                                                             'WBCT',
                                                                                             'YTI']}]}]}]},
 'turn_times_polb': {'searchRequests': [{'fromDate': '2026-12-01',
                                         'toDate': '2027-01-01',
                                         'searchParameters': [{'key': 'byTerminalName',
                                                               'children': [{'key': 'byShift',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]},
                                                                            {'key': 'byFullDay',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]}],
                                                               'firstSortPreference': {'orderBy': 'KEY',
                                                                                       'orderByDirection': 'ASC'},
                                                               'filters': [{'filterKey': 'terminalName',
                                                                            'filterValues': ['ITS',
                                                                                             'LBCT',
                                                                                             'LBCT Pier E',
                                                                                             'PCT',
                                                                                             'SSA Pier A',
                                                                                             'Matson',
                                                                                             'SSA-A',
                                                                                             'SSA-C',
                                                                                             'TTI']}]}]},
                                        {'fromDate': '2026-12-01',
                                         'toDate': '2027-01-01',
                                         'searchParameters': [{'key': 'byConstant',
                                                               'children': [{'key': 'byFullDay',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]},
                                                                            {'key': 'byShift',
                                                                             'children': [{'key': 'byAverageTotalTurnTime',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageTerminalAverage',
                                                                                           'children': []},
                                                                                          {'key': 'byAverageInQueueAverage',
                                                                                           'children': []},
                                                                                          {'key': 'bySumGateMoves',
                                                                                           'children': []}]}],
                                                               'filters': [{'filterKey': 'terminalName',
                                                                            'filterValues': ['ITS',
                                                                                             'LBCT',
                                                                                             'LBCT Pier E',
                                                                                             'PCT',
                                                                                             'SSA Pier A',
                                                                                             'Matson',
                                                                                             'SSA-A',
                                                                                             'SSA-C',
                                                                                             'TTI']}]}]}]},
 'terminal_inventory': {'fromDate': '2026-09-08T17:21:02.738Z',
                        'toDate': '2026-12-07T18:21:02.738Z',
                        'searchParameters': [{'key': 'byLoadEmpty',
                                              'children': [{'key': 'byDischargedAndNotOutgated',
                                                            'children': []}],
                                              'filters': [{'filterKey': 'shipmentStatusCd',
                                                           'filterValues': ['UV', 'I', 'AR', 'UR']}]}]},
 'completed_dwell': {'searchRequests': [{'fromDate': '2026-11-07',
                                         'toDate': '2026-12-07T23:59:59',
                                         'searchParameters': [{'key': 'byStatus',
                                                               'children': [{'key': 'byDischargedAndOutgatedByLocal',
                                                                             'children': []},
                                                                            {'key': 'byDischargedAndOutgatedByRail',
                                                                             'children': []}]}]},
                                        {'fromDate': '2026-11-07',
                                         'toDate': '2026-12-07T23:59:59',
                                         'searchParameters': [{'key': 'byStatus',
                                                               'children': [{'key': 'byAverageDischargedAndOutgated',
                                                                             'children': []}]}]},
                                        {'fromDate': '2026-10-08',
                                         'toDate': '2026-12-07T23:59:59',
                                         'searchParameters': [{'key': 'byStatus',
                                                               'children': [{'key': 'byAverageDischargedAndOutgated',
                                                                             'children': []}]}]},
                                        {'fromDate': '2026-09-08',
                                         'toDate': '2026-12-07T23:59:59',
                                         'searchParameters': [{'key': 'byStatus',
                                                               'children': [{'key': 'byAverageDischargedAndOutgated',
                                                                             'children': []}]}]}]},
 'container_moves': {'fromDate': '2026-11-07T18:21:02.746Z',
                     'toDate': '2026-12-07T18:21:02.746Z',
                     'searchParameters': [{'key': 'byDateHistogram',
                                           'children': [{'key': 'byStatus',
                                                         'children': [{'key': 'byContainerMoves',
                                                                       'children': []}]}],
                                           'filterByMinCount': 1,
                                           'histogramInterval': '1w',
                                           'offset': '-1d',
                                           'timeZone': '-07:00'}]}}


def _sunday_on_or_before(day: date) -> date:
    return day - timedelta(days=(day.weekday() + 1) % 7)


def _iso(day: date, include_time: bool = False) -> str:
    return day.isoformat() + ("T00:00:00" if include_time else "")


def _set_dates(obj: Any, pairs: list[tuple[date, date]], counter: list[int] | None = None) -> None:
    """Assign date pairs depth-first to objects having fromDate/toDate."""
    counter = counter if counter is not None else [0]
    if isinstance(obj, dict):
        if "fromDate" in obj and "toDate" in obj:
            index = min(counter[0], len(pairs) - 1)
            start, end = pairs[index]
            include_time = "T" in str(obj.get("fromDate", ""))
            obj["fromDate"] = _iso(start, include_time)
            obj["toDate"] = _iso(end, include_time)
            counter[0] += 1
        for value in obj.values():
            _set_dates(value, pairs, counter)
    elif isinstance(obj, list):
        for value in obj:
            _set_dates(value, pairs, counter)


def build_request_body(dataset: str, run_timestamp: datetime) -> dict[str, Any]:
    """Return a fresh request body with date windows relative to the run date."""
    body = copy.deepcopy(REQUEST_TEMPLATES[dataset])
    local_day = run_timestamp.astimezone(LA).date()
    sunday = _sunday_on_or_before(local_day)

    if dataset == "import_volumes":
        current = (sunday - timedelta(weeks=2), sunday + timedelta(weeks=3))
        prior = (current[0] - timedelta(weeks=52), current[1] - timedelta(weeks=52))
        _set_dates(body, [current, prior, current])
    elif dataset == "berth_metrics":
        _set_dates(body, [(local_day - timedelta(days=30), local_day + timedelta(days=1))])
    elif dataset == "weekly_volumes":
        _set_dates(body, [(sunday - timedelta(weeks=64), sunday + timedelta(days=6))])
    elif dataset in ("turn_times_pola", "turn_times_polb"):
        # Dashboard turn-time cards use the latest completed or available reporting day.
        _set_dates(body, [(local_day - timedelta(days=1), local_day)] * 4)
    elif dataset == "terminal_inventory":
        _set_dates(body, [(local_day - timedelta(days=90), local_day)])
    elif dataset == "completed_dwell":
        _set_dates(body, [
            (local_day - timedelta(days=30), local_day),
            (local_day - timedelta(days=30), local_day),
            (local_day - timedelta(days=60), local_day),
            (local_day - timedelta(days=90), local_day),
        ])
    elif dataset == "container_moves":
        _set_dates(body, [(local_day - timedelta(days=30), local_day)])
    return body


def _response(value: Any) -> dict[str, Any]:
    return value.get("response", value) if isinstance(value, dict) else value


def _aggs(value: Any) -> dict[str, Any]:
    return _response(value)["aggregations"]


def _buckets(value: dict[str, Any], *path: str) -> list[dict[str, Any]]:
    current: Any = value
    for key in path:
        current = current[key]
    return current.get("buckets", current)


def _value(container: dict[str, Any], key: str) -> Any:
    return container[key]["value"]


def _base(dataset: str, url: str, run: datetime, port_code: str = "USLAX", **more: Any) -> dict[str, Any]:
    return {
        "port_code": port_code,
        "source_system": SOURCE_SYSTEM,
        "source_dataset": dataset,
        "snapshot_date": run.date(),
        "snapshot_timestamp_utc": run,
        "source_url": url,
        **more,
    }


def _period(run: datetime, days: int) -> tuple[str, str]:
    end = run.astimezone(LA).date()
    return (end - timedelta(days=days)).isoformat(), end.isoformat()


def normalize_import_volumes(payload: list[Any], url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]
    current=_buckets(_aggs(payload[0]),"byDateHistogram")
    equipment={"bySum20FtContainers":20,"bySum40FtContainers":40,"bySum45FtContainers":45}
    for bucket in current:
        start=bucket["key_as_string"][:10]; end=(date.fromisoformat(start)+timedelta(days=6)).isoformat()
        rows.append(make_record(**_base("import_volumes",url,run,source_metric="bySumAllContainers"),record_date=start,period_start_date=start,period_end_date=end,time_grain="week",cargo_direction="import",load_status="loaded",metric="projected_loaded_import_containers",value=_value(bucket,"bySumAllContainers"),unit="containers",aggregation_method="sum"))
        for field,length in equipment.items():
            rows.append(make_record(**_base("import_volumes",url,run,source_metric=field),record_date=start,period_start_date=start,period_end_date=end,time_grain="week",cargo_direction="import",load_status="loaded",equipment_length_ft=length,metric="projected_loaded_import_equipment",value=_value(bucket,field),unit="containers",aggregation_method="sum"))
    # Individual planned vessel arrivals plus a daily count.
    for bucket in _buckets(_aggs(payload[2]),"byDateHistogram"):
        day=bucket["key_as_string"][:10]
        vessels=_buckets(bucket,"byVesselsCardinality")
        rows.append(make_record(**_base("import_volumes",url,run,source_metric="byVesselsCardinality"),record_date=day,time_grain="day",metric="projected_vessel_calls",value=len(vessels),unit="vessel_calls",aggregation_method="distinct_count"))
        for vessel in vessels:
            rows.append(make_record(**_base("import_volumes",url,run,source_metric="byVesselsCardinality"),record_date=day,time_grain="event",entity_type="vessel",entity=vessel["key"],metric="projected_vessel_arrival",value=1,unit="vessel",aggregation_method="count"))
    return rows


def normalize_appointments(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]; day=run.astimezone(LA).date()
    shift_map={"shift1":"first_shift","shift2":"second_shift","shiftAvg":"reported_shift_average"}
    for terminal in _buckets(_aggs(payload),"byTerminalName"):
        for item in _buckets(terminal,"byShift"):
            for field,metric in (("byEstimated","estimated_appointments"),("byFulfilled","fulfilled_appointments")):
                rows.append(make_record(**_base("appointments",url,run,source_metric=field),record_date=day,time_grain="snapshot",terminal=terminal["key"],shift=shift_map.get(item["key"],item["key"]),metric=metric,value=_value(item,field),unit="appointments",aggregation_method="sum"))
    return rows


def normalize_planned_totals(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]
    for bucket in _buckets(_aggs(payload),"byTotalPlannedVessels"):
        day=bucket["key_as_string"][:10]
        rows += [
            make_record(**_base("planned_totals",url,run,source_metric="byTotalPlannedVessels"),record_date=day,time_grain="snapshot",metric="planned_vessels",value=bucket["doc_count"],unit="vessels",aggregation_method="count"),
            make_record(**_base("planned_totals",url,run,source_metric="byTotalPlannedContainers"),record_date=day,time_grain="snapshot",cargo_direction="import",load_status="loaded",metric="planned_loaded_import_containers",value=_value(bucket,"byTotalPlannedContainers"),unit="containers",aggregation_method="sum"),
        ]
    return rows


def normalize_berth(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    ag=_aggs(payload); start,end=_period(run,30); rows=[]
    vessels=_buckets(ag,"byVesselsAtBerth")
    rows.append(make_record(**_base("berth_metrics",url,run,source_metric="byVesselsAtBerth"),record_date=end,period_start_date=start,period_end_date=end,time_grain="rolling_period",rolling_period_days=30,metric="vessels_at_berth",value=len(vessels),unit="vessels",aggregation_method="distinct_count"))
    rows.append(make_record(**_base("berth_metrics",url,run,source_metric="byAverageTimeAtBerth"),record_date=end,period_start_date=start,period_end_date=end,time_grain="rolling_period",rolling_period_days=30,metric="average_time_at_berth",value=_value(ag,"byAverageTimeAtBerth"),unit="days",aggregation_method="average"))
    for item in vessels:
        rows.append(make_record(**_base("berth_metrics",url,run,source_metric="byVesselsAtBerth"),record_date=end,time_grain="snapshot",entity_type="vessel",entity=item["key"],metric="vessel_at_berth",value=1,unit="vessel",aggregation_method="count"))
    return rows


def normalize_anchorage(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]
    for hit in payload["hits"]["hits"]:
        item=hit["_source"]
        attrs={k:item.get(k) for k in ("expectedBirth","expectedBirthDate","daysAtAnchor","status","teuCapacity","teuVolume","createdOn")}
        rows.append(make_record(**_base("anchorage",url,run,source_metric="anchorage_record",source_category=item.get("status",""),attributes=attrs),record_date=item["arrival"],time_grain="event",entity_type="vessel",entity=item["vesselName"],terminal=item.get("terminalName",""),metric="inbound_vessel",value=1,unit="vessel",aggregation_method="count"))
    return rows


def normalize_weekly_volumes(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]
    for bucket in _buckets(_aggs(payload),"byDateHistogram"):
        start=bucket["key_as_string"][:10]; end=(date.fromisoformat(start)+timedelta(days=6)).isoformat()
        rows.append(make_record(**_base("weekly_volumes",url,run,source_metric="bySumInboundFullContainers"),record_date=start,period_start_date=start,period_end_date=end,time_grain="week",cargo_direction="import",load_status="loaded",metric="loaded_import_containers",value=_value(bucket,"bySumInboundFullContainers"),unit="containers",aggregation_method="sum"))
    return rows


def normalize_turn_times(dataset: str, payload: list[Any], url: str, run: datetime, port_code: str) -> list[dict[str, Any]]:
    rows=[]; start,end=_period(run,1)
    metrics=(("byAverageTerminalAverage","average_terminal_transaction_time","minutes","average"),("byAverageInQueueAverage","average_queue_time","minutes","average"),("byAverageTotalTurnTime","average_total_truck_turn_time","minutes","average"),("bySumGateMoves","gate_moves","moves","sum"))
    def add_group(terminal: str, group: dict[str,Any], shift: str):
        for field,metric,unit,method in metrics:
            rows.append(make_record(**_base(dataset,url,run,port_code=port_code,source_metric=field),record_date=end,period_start_date=start,period_end_date=end,time_grain="day",terminal=terminal,shift=shift,metric=metric,value=_value(group,field),unit=unit,aggregation_method=method))
    terminals=_buckets(_aggs(payload[0]),"filter","byTerminalName")
    for terminal in terminals:
        for shift in _buckets(terminal,"byShift"): add_group(terminal["key"],shift,shift["key"])
        for full in _buckets(terminal,"byFullDay"): add_group(terminal["key"],full,"full_day")
    # Port-wide cards from the second response.
    for constant in _buckets(_aggs(payload[1]),"filter","byConstant"):
        for shift in _buckets(constant,"byShift"): add_group("ALL_TERMINALS",shift,shift["key"])
        for full in _buckets(constant,"byFullDay"): add_group("ALL_TERMINALS",full,"full_day")
    return rows


def normalize_terminal_inventory(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]; day=run.astimezone(LA).date()
    for load in _buckets(_aggs(payload),"filter","byLoadEmpty"):
        load_status="empty" if load["key"].lower().startswith("empty") else "loaded"
        for band in _buckets(load,"byDischargedAndNotOutgated"):
            rows.append(make_record(**_base("terminal_inventory",url,run,source_metric="byDischargedAndNotOutgated",source_category=band["key_as_string"]),record_date=day,time_grain="snapshot",load_status=load_status,inventory_status="discharged_not_outgated",dwell_lower_days=band.get("from",""),dwell_upper_days=band.get("to",""),metric="terminal_container_inventory_by_dwell",value=band["doc_count"],unit="containers",aggregation_method="count"))
    return rows


def normalize_completed_dwell(payload: list[Any], url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]; end=run.astimezone(LA).date()
    # Distribution is the 30-day first response; select the mode-specific aggregation only.
    for status in _buckets(_aggs(payload[0]),"byStatus"):
        mode="local_truck" if status["key"]=="LOCAL" else "rail"
        agg="byDischargedAndOutgatedByLocal" if mode=="local_truck" else "byDischargedAndOutgatedByRail"
        for band in _buckets(status,agg):
            rows.append(make_record(**_base("completed_dwell",url,run,source_metric=agg,source_category=band["key_as_string"]),record_date=end,period_start_date=end-timedelta(days=30),period_end_date=end,time_grain="rolling_period",transport_mode=mode,dwell_lower_days=band.get("from",""),dwell_upper_days=band.get("to",""),rolling_period_days=30,metric="completed_container_dwell_distribution",value=band["doc_count"],unit="containers",aggregation_method="count"))
    for response,days in zip(payload[1:],[30,60,90]):
        for status in _buckets(_aggs(response),"byStatus"):
            mode="local_truck" if status["key"]=="LOCAL" else "rail"
            rows.append(make_record(**_base("completed_dwell",url,run,source_metric="byAverageDischargedAndOutgated"),record_date=end,period_start_date=end-timedelta(days=days),period_end_date=end,time_grain="rolling_period",transport_mode=mode,rolling_period_days=days,metric="average_completed_container_dwell",value=_value(status,"byAverageDischargedAndOutgated"),unit="days",aggregation_method="average"))
    return rows


def normalize_container_moves(payload: Any, url: str, run: datetime) -> list[dict[str, Any]]:
    rows=[]
    for bucket in _buckets(_aggs(payload),"byDateHistogram"):
        # Epoch local buckets avoid DST anomalies visible in key_as_string.
        start=datetime.fromtimestamp(bucket["key"]/1000,tz=timezone.utc).astimezone(LA).date()
        end=start+timedelta(days=6)
        for status in _buckets(bucket,"byStatus"):
            mode="local_truck" if status["key"]=="LOCAL" else "rail"
            for move in _buckets(status,"byContainerMoves"):
                rows.append(make_record(**_base("container_moves",url,run,source_metric="byContainerMoves",source_category=move["key"]),record_date=start,period_start_date=start,period_end_date=end,time_grain="week",transport_mode=mode,movement_direction=move["key"],metric="container_moves",value=move["doc_count"],unit="container_moves",aggregation_method="count"))
    return rows


NORMALIZERS = {
    "import_volumes": normalize_import_volumes,
    "appointments": normalize_appointments,
    "planned_totals": normalize_planned_totals,
    "berth_metrics": normalize_berth,
    "anchorage": normalize_anchorage,
    "weekly_volumes": normalize_weekly_volumes,
    "terminal_inventory": normalize_terminal_inventory,
    "completed_dwell": normalize_completed_dwell,
    "container_moves": normalize_container_moves,
}


def post_json(session: requests.Session, url: str, body: dict[str, Any]) -> Any:
    last_error=None
    for attempt in range(1,MAX_RETRIES+1):
        try:
            response=session.post(url,json=body,timeout=TIMEOUT_SECONDS)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException,ValueError) as exc:
            last_error=exc
            if attempt<MAX_RETRIES: time.sleep(2**(attempt-1))
    raise RuntimeError(f"POST failed after {MAX_RETRIES} attempts: {url}: {last_error}")


def extract_pola_signal(session: requests.Session | None=None, run_timestamp: datetime | None=None) -> list[dict[str,Any]]:
    """Fetch Signal datasets. Includes Signal-defined turn times for both ports."""
    run=run_timestamp or datetime.now(timezone.utc)
    if run.tzinfo is None: run=run.replace(tzinfo=timezone.utc)
    owned=session is None; session=session or requests.Session()
    session.headers.update({"Accept":"application/json","Content-Type":"application/json","Origin":BASE_URL,"Referer":BASE_URL+"/","User-Agent":USER_AGENT})
    rows=[]; failures=[]
    try:
        for dataset,path in URLS.items():
            url=BASE_URL+path
            try:
                payload=post_json(session,url,build_request_body(dataset,run))
                if dataset=="turn_times_pola": normalized=normalize_turn_times(dataset,payload,url,run,"USLAX")
                elif dataset=="turn_times_polb": normalized=normalize_turn_times(dataset,payload,url,run,"USLGB")
                else: normalized=NORMALIZERS[dataset](payload,url,run)
                rows.extend(normalized); logging.info("Signal %s: %d normalized rows",dataset,len(normalized))
            except Exception as exc:
                logging.exception("Signal endpoint failed: %s",dataset); failures.append(f"{dataset}: {exc}")
    finally:
        if owned: session.close()
    if failures: raise RuntimeError("Signal extraction failed: "+"; ".join(failures))
    return rows


def main() -> int:
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    records=extract_pola_signal(); total,incoming=upsert_csv(OUTPUT_FILE,records)
    logging.info("Wrote %d deduplicated records to %s (%d normalized this run)",total,OUTPUT_FILE,incoming)
    return 0

if __name__=="__main__":
    try: sys.exit(main())
    except Exception:
        logging.exception("Port Optimizer Signal extraction failed"); sys.exit(1)
