"""Isolated A/B contact benchmark: same fixtures and latency model in each revision.

Run with a repository checkout as argv[1]. No real Google/Redis/network calls.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import sys
import threading
import time
from unittest.mock import patch
from urllib.parse import quote
import uuid

root = Path(sys.argv[1]).resolve()
case = sys.argv[2]
rounds = int(sys.argv[3])
sys.path[:0] = [str(root / "web-app/tests"), str(root / "web-app")]
os.environ.update(APP_ENV="test", GOOGLE_CREDENTIALS="{}", FLASK_SECRET_KEY="isolated-benchmark",
                  SHEET_KEY="synthetic-only", CRM_WRITE_LOCK_URL="", PLANNING_DISTRIBUTED_LOCK_URL="",
                  CRM_AUTOMATED_WRITERS_COORDINATED="false", CRM_RISKY_OPERATIONS_STOPPED="false",
                  PERFORMANCE_LOGGING_ENABLED="false")
from test_planning import FakeWorksheet, FakeSpreadsheet, NOW
import app as a
from planning_suggestions import SUGGESTIONS_SHEET, SUGGESTION_COLUMNS, SCORE_EVENTS_SHEET, SCORE_EVENT_COLUMNS

N = 2111
ORDER_N = 3640
CONTACT_N = 2476
PLANNED_N = 1656
# Approximate, fixed synthetic latency per adapter operation; not real API data.
DELAYS = {"full_read": 0.30, "header_read": 0.20, "metadata": 0.15,
          "write": 0.25}
if case == "cpu-four":
    DELAYS = {key: 0.0 for key in DELAYS}
workers = 4 if case in {"warm-four", "followup-four", "cpu-four"} else 1
with_followup = case == "followup-four"
warm = case != "cold-single"
clock = NOW
old = (clock - timedelta(days=30)).isoformat()
later = (clock + timedelta(days=3)).replace(hour=11, minute=0).isoformat()
owners = [{"name": f"Test Seller {i}", "user_name": f"seller{i}", "role": "Account Manager",
           "active": "Y", "admin": "N", "email": f"seller{i}@example.invalid"} for i in range(4)]
formats = ["ICA Maxi", "Coop", "ICA Kvantum", "ICA Nära"]
customers = [{"customer": f"{formats[i % 4]} Testbutik {i:04d}",
              "customer_id": str(uuid.UUID(int=i+1)), "customer_number": f"TEST-{i:04d}",
              "sales_person": owners[i % 4]["name"], "customer_segment": "ABC"[i % 3],
              "row": i+2} for i in range(N)]

class Meter:
    def __init__(self):
        self.lock = threading.Lock()
        self.counts = Counter()
        self.enabled = False

    def hit(self, kind):
        if self.enabled:
            with self.lock:
                self.counts[kind] += 1
            if DELAYS[kind]:
                time.sleep(DELAYS[kind])

class TimedSheet(FakeWorksheet):
    def __init__(self, meter, title, headers, rows=()):
        self.meter = meter
        super().__init__(title, headers, rows)

    def get_all_values(self):
        self.meter.hit("full_read")
        return super().get_all_values()

    def row_values(self, row):
        self.meter.hit("header_read")
        return super().row_values(row)

    def batch_update(self, data, value_input_option=None):
        self.meter.hit("write")
        return super().batch_update(data, value_input_option)

    def update_cell(self, row, column, value):
        self.meter.hit("write")
        return super().update_cell(row, column, value)

    def update(self, values, range_name=None, **kwargs):
        self.meter.hit("write")
        return super().update(values, range_name, **kwargs)

    def append_row(self, values, value_input_option=None):
        self.meter.hit("write")
        return super().append_row(values, value_input_option)

    def append_rows(self, values, value_input_option=None):
        self.meter.hit("write")
        return super().append_rows(values, value_input_option)

    def resize(self, rows=None, cols=None):
        self.meter.hit("write")
        return super().resize(rows=rows, cols=cols)

class TimedBook(FakeSpreadsheet):
    def __init__(self, meter, sheets):
        self.meter = meter
        super().__init__(sheets)
        self._store_tracker_enable_read_cache = True

    def worksheet(self, title):
        self.meter.hit("metadata")
        return super().worksheet(title)

    def add_worksheet(self, title, rows, cols):
        self.meter.hit("write")
        sheet = TimedSheet(self.meter, title, [])
        sheet.row_count, sheet.col_count = int(rows), int(cols)
        self.sheets[title] = sheet
        self.added_sheets.append(title)
        return sheet

def make_book(meter):
    def sheet(title, headers, rows=()):
        return TimedSheet(meter, title, headers, rows)
    # Seed histories across the full customer universe. Targets 0..3 have
    # historical orders/contacts, but no open planning collision in direct cases.
    orders = []
    for i in range(ORDER_N):
        c = customers[i % N]
        day = (clock - timedelta(days=10 + i % 120)).date().isoformat()
        orders.append({"Reference": f"ORDER-{i}", "Order date": day, "Delivery date": day,
                       "Customer": c["customer"], "Customer number": c["customer_number"],
                       "customer_id": c["customer_id"], "Quantity": str(8 + i % 32),
                       "Total": str(500 + i % 700), "Currency": "SEK", "SKU": "TEST",
                       "Product": "Synthetic product", "Unit": "DFP"})
    contacts = []
    for i in range(CONTACT_N):
        c = customers[i % N]
        occurred = (clock - timedelta(days=7 + i % 100)).isoformat()
        contacts.append({"contact_id": f"history-{i}", "date_time": occurred, "recorded_at": occurred,
                         "customer_id": c["customer_id"], "customer": c["customer"],
                         "sales_person": c["sales_person"], "contact_channel": "Telefon",
                         "result": "Positiv" if i % 3 else "Ej anträffbar",
                         "comment": "Synthetic history"})
    plans = []
    for i in range(PLANNED_N):
        target = with_followup and i < workers
        c = customers[i if target else 4 + i % (N-4)]
        owner = owners[(i if target else 4 + i % (N-4)) % 4]
        planned_at = (clock - timedelta(minutes=45)).isoformat() if target else (
            clock + timedelta(days=1 + i % 10)).replace(hour=9, minute=0).isoformat()
        plans.append(a.build_planned_activity_row(
            activity_id=f"plan-{i}", owner=owner, customer=c, contact_type="visit",
            scheduled_at=planned_at, status="planned", source="manual",
            created_at=old, updated_at=old, client_request_id=f"seed-{i}"))
    return TimedBook(meter, [
        sheet("customers_enriched", a.CUSTOMER_COLUMNS, customers),
        sheet(a.USERS_SHEET, a.USER_COLUMNS, owners),
        sheet("order_rows", a.ORDER_COLUMNS, orders),
        sheet("sales_activities", a.CONTACT_COLUMNS, contacts),
        sheet(a.PLANNED_ACTIVITIES_SHEET, a.PLANNED_ACTIVITY_COLUMNS, plans),
        sheet(a.CUSTOMER_STATE_EVENTS_SHEET, a.STATE_EVENT_COLUMNS),
        sheet(a.EMAIL_MESSAGES_SHEET, a.EMAIL_MESSAGES_COLUMNS),
        sheet(a.EMAIL_RECIPIENTS_SHEET, a.EMAIL_RECIPIENTS_COLUMNS),
        sheet(SUGGESTIONS_SHEET, SUGGESTION_COLUMNS),
        sheet(SCORE_EVENTS_SHEET, SCORE_EVENT_COLUMNS),
    ])

def percentile(samples, p):
    return round(sorted(samples)[max(0, math.ceil(len(samples)*p)-1)], 3)

def check_saved(book, responses, clients, payloads, urls):
    saved = book.sheets["sales_activities"].dict_rows()[CONTACT_N:]
    ids = {row["contact_id"] for row in saved}
    assert len(saved) == len(ids) == workers, ("contact count", len(saved), len(ids), workers)
    by_id = {row["contact_id"]: row for row in saved}
    plan_rows = book.sheets[a.PLANNED_ACTIVITIES_SHEET].dict_rows()
    by_plan = {row["planned_activity_id"]: row for row in plan_rows}
    assert len(plan_rows) == PLANNED_N + (workers if with_followup else 0)
    for i, response in enumerate(responses):
        data = response["body"]
        assert response["status"] == 200 and data.get("ok") and data.get("contact_saved"), response
        row = by_id[data["contact_id"]]
        assert row["customer_id"] == customers[i]["customer_id"]
        assert row["sales_person"] == owners[i]["name"]
        assert row["priority_snapshot_quality"] == "exact", row["priority_snapshot_quality"]
        assert row["priority_score_at_contact"] not in ("", None)
        assert row["priority_percentile_at_contact"] not in ("", None)
        if with_followup:
            plan = by_plan[f"plan-{i}"]
            followup = by_plan[data["follow_up"]["planned_activity_id"]]
            assert plan["status"] == "completed" and plan["completed_contact_id"] == row["contact_id"]
            assert followup["source"] == "follow_up" and followup["source_contact_id"] == row["contact_id"]
            assert followup["user_name"] == owners[i]["user_name"]
            assert row["follow_up_date"] == later[:10]
        # Replay the identical request outside the measured interval.
        replay = clients[i].post(urls[i], json=payloads[i])
        assert replay.status_code == 200 and replay.get_json().get("duplicate"), replay.get_json()
    assert book.sheets["sales_activities"].dict_rows()[CONTACT_N:] == saved
    assert book.sheets[a.PLANNED_ACTIVITIES_SHEET].dict_rows() == plan_rows
    # Deterministic equality for single-seller runs; concurrent ordering may
    # change the exact pre-contact state, so use per-run invariants instead.
    canonical = [{key: row.get(key) for key in a.CONTACT_ANALYTICS_COLUMNS}
                 for row in sorted(saved, key=lambda row: row["customer_id"])]
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, default=str).encode()).hexdigest()

def one_round(round_id):
    meter = Meter()
    a._sheet_read_cache.clear()
    a.invalidate_priority_snapshot()
    a._email_sheets_cache = None
    a.app.config.update(TESTING=True, SECRET_KEY="isolated-benchmark")
    with ExitStack() as stack:
        stack.enter_context(patch.object(a, "stockholm_now", return_value=clock))
        stack.enter_context(patch.object(a, "stockholm_today", return_value=clock.date()))
        book = make_book(meter)
        stack.enter_context(patch.object(a, "get_spreadsheet_with_retry", return_value=book))
        stack.enter_context(patch.object(a, "get_spreadsheet", return_value=book))
        stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("External HTTP forbidden")))
        stack.enter_context(patch.object(a.gspread, "authorize", side_effect=AssertionError("Real Sheets forbidden")))
        clients, payloads, urls = [], [], []
        for i in range(workers):
            client = a.app.test_client()
            with client.session_transaction() as session:
                session["user"] = a.public_user(owners[i])
            clients.append(client)
            urls.append("/customers/" + quote(customers[i]["customer"], safe="") + "/contacts")
            payload = {"customer_id": customers[i]["customer_id"],
                       "date_time": (clock - timedelta(minutes=15)).isoformat(),
                       "contact_channel": "Besök", "result": "Positiv",
                       "polarbar": "1", "comment": "Synthetic field visit",
                       "client_request_id": f"bench-{round_id}-{i}"}
            if with_followup:
                payload.update(planned_activity_id=f"plan-{i}", follow_up={
                    "enabled": True, "contact_type": "Telefon",
                    "scheduled_at": later, "note": "Synthetic follow-up"})
            payloads.append(payload)
        if warm:
            a.get_authoritative_priority_snapshot(book, today=clock.date(), as_of=clock,
                                                  live=True, read_only=True)
        barrier = threading.Barrier(workers)
        def save(i):
            barrier.wait(timeout=10)
            start = time.perf_counter()
            response = clients[i].post(urls[i], json=payloads[i])
            return {"ms": round((time.perf_counter()-start)*1000, 3),
                    "status": response.status_code, "body": response.get_json()}
        meter.enabled = True
        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            responses = list(pool.map(save, range(workers)))
        wall_ms = round((time.perf_counter()-start)*1000, 3)
        meter.enabled = False
        digest = check_saved(book, responses, clients, payloads, urls)
        return {"latencies_ms": [r["ms"] for r in responses],
                "statuses": [r["status"] for r in responses],
                "wall_ms": wall_ms, "adapter_calls": dict(meter.counts), "digest": digest}

results = [one_round(i) for i in range(rounds)]
samples = [ms for r in results for ms in r["latencies_ms"]]
counts = Counter()
for r in results:
    counts.update(r["adapter_calls"])
summary = {"case": case, "rounds": rounds, "workers": workers, "requests": len(samples),
           "median_ms": round(statistics.median(samples), 3),
           "p95_ms": percentile(samples, .95), "max_ms": max(samples),
           "median_wave_ms": round(statistics.median(r["wall_ms"] for r in results), 3),
           "adapter_calls_per_contact": {k: round(v/len(samples), 3) for k,v in sorted(counts.items())},
           "statuses": dict(Counter(s for r in results for s in r["statuses"])),
           "replay_and_data_integrity": "pass", "delays_seconds": DELAYS,
           "digests": [r["digest"] for r in results], "waves": results}
print("CONTACT_BENCHMARK " + json.dumps(summary, sort_keys=True), flush=True)
