"""Daily CircleCI billing baseline and deduplicated local credit accounting."""
from __future__ import annotations

import asyncio
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING
import gzip
import io
from math import ceil
from urllib.parse import urlsplit
from urllib.request import Request, build_opener

from runnermeld_provider_base.publication import ACTIVE_RESOURCE_STATES
from runnermeld_provider_base.runner import NoRedirect
from runnermeld_provider_base.store import StorageReadError

from .shapes import SHAPES
from .client import CircleCiApiError, _uuid

FREE_CREDITS = 30_000  # CircleCI Free, ordinary monthly pool, not OSS add-ons.
INITIAL_RESERVATION_MINUTES = 10
FREE_JOB_MAX_MINUTES = 60  # Vendor job timeout, not a launch reservation.
# Fixed display reference (Linux VM Medium); never used for admission.
LINUX_EQUIVALENT_CREDITS_PER_MINUTE = 10
MAX_REPORT = 100_000_000
MAX_AGE = timedelta(hours=36)
STATE_ID = "circleci-billing"


def calendar_month(now):
    start = now.astimezone(timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    end = (start + timedelta(days=32)).replace(day=1)
    return start, end


def iso_time(value):
    time = datetime.fromisoformat(value)
    if time.tzinfo is None:
        raise ValueError("CircleCI timestamp has no offset")
    return time.astimezone(timezone.utc)


def download_report(url):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None or parsed.password is not None
            or not (parsed.hostname.endswith(".amazonaws.com") or
                    parsed.hostname.endswith(".storage.googleapis.com") or parsed.hostname == "storage.googleapis.com")):
        raise ValueError("Unexpected CircleCI report download origin")
    # The returned URLs are already signed. Never send the API PAT to storage.
    with build_opener(NoRedirect()).open(Request(url), timeout=20) as response:
        data = response.read(MAX_REPORT + 1)
    if data.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
            data = stream.read(MAX_REPORT + 1)
    if len(data) > MAX_REPORT:
        raise ValueError("CircleCI report exceeded its transfer budget")
    return data


def parse_parts(parts, org_id, local_jobs):
    seen = {}
    billed = set()
    for data in parts:
        rows = csv.DictReader(io.StringIO(data.decode("utf-8-sig")))
        # The exported column labels are uppercase on live CircleCI.
        fields = {"ORGANIZATION_ID", "JOB_ID", "JOB_RUN_STOPPED_AT", "TOTAL_CREDITS"}
        if not fields <= set(rows.fieldnames or []):
            raise ValueError("Incomplete CircleCI usage report schema")
        for row in rows:
            if (row.get("ORGANIZATION_ID") != org_id or None in row
                    or not all(row.get(key) for key in ("JOB_ID", "TOTAL_CREDITS"))):
                raise ValueError("Unverifiable CircleCI billable job")
            uid = _uuid(row["JOB_ID"])
            amount = Decimal(row["TOTAL_CREDITS"])
            if not amount.is_finite() or not 0 <= amount <= MAX_REPORT:
                raise ValueError("Invalid CircleCI credit amount")
            stopped = row.get("JOB_RUN_STOPPED_AT")
            if uid in seen and seen[uid] != (amount, stopped):
                raise ValueError("Conflicting CircleCI job charge rows")
            seen[uid] = amount, stopped
            if uid in local_jobs and stopped:
                billed.add(uid)
    total = sum((amount for amount, _ in seen.values()), Decimal(0))
    return int(total.to_integral_value(rounding=ROUND_CEILING)), sorted(billed)


def reservation_credits(rate):
    return rate * INITIAL_RESERVATION_MINUTES


def projection(snapshot, resources, now, org_id, rates, *, free_plan):
    """Subtract all organization charges (conservative if OSS is a separate pool)."""
    if free_plan is not True or not snapshot:
        return None
    start, reset = calendar_month(now)
    charge = snapshot.get("used")
    try:
        through = iso_time(snapshot["through"])
    except (KeyError, ValueError, TypeError):
        return None
    if (snapshot.get("org_id") != org_id or snapshot.get("cycle") != start.isoformat()
            or type(charge) is not int or charge < 0 or not start <= through <= now or now - through > MAX_AGE):
        return None
    billed = set(snapshot.get("billed_jobs", []))
    costs = {sid: reservation_credits(rate) for sid, rate in rates.items()}
    pending = reserved = 0
    for row in resources.values():
        receipt = row.get("circleci_run")
        if not receipt:
            if row.get("state") in ACTIVE_RESOURCE_STATES:
                hold = row.get("circleci_reservation")
                # Old unsubmitted allocations have no pinned rate. Hold their
                # observed spec cost while they drain, or the pool if unknown.
                reserved += hold["credits_reserved"] if hold else costs.get(row.get("spec_id"), FREE_CREDITS)
            continue
        if (receipt.get("submission") == "rejected"
                or receipt.get("org", org_id) != org_id):
            continue
        ended = receipt.get("billing_ended_at")
        if ended and iso_time(ended) < start:
            continue
        key = receipt.get("job_uuid")
        if key in billed and ended:
            continue
        maximum = receipt.get("credits_reserved")
        if type(maximum) is not int or maximum <= 0:
            maximum = FREE_CREDITS  # No trustworthy reserve on this receipt.
        # Keep legacy active receipts at the ten-minute floor while they
        # drain. Terminal debit and authoritative dedup use their old facts.
        requested = receipt.get("approval_requested_at")
        resource_rate = receipt.get("credits_rate")
        rate_known = type(resource_rate) is int and resource_rate > 0
        if not ended:
            initial = reservation_credits(resource_rate) if rate_known else costs.get(row.get("spec_id"), 0)
            maximum = max(maximum, initial)
        if requested and rate_known:
            metered_from = max(start, iso_time(requested))
            metered_to = iso_time(ended) if ended else now
            minutes = min(FREE_JOB_MAX_MINUTES, max(0, (metered_to - metered_from).total_seconds() / 60))
            maximum = max(maximum, ceil(resource_rate * minutes))
        if ended:
            measured = receipt.get("estimated_credits")
            pending += measured if type(measured) is int and measured >= 0 else maximum
        else:
            # Active or ambiguous submissions retain their local reserve.
            reserved += maximum
    remaining = max(0, FREE_CREDITS - charge - pending - reserved)
    display = {"limit": FREE_CREDITS // LINUX_EQUIVALENT_CREDITS_PER_MINUTE,
               "remaining": remaining // LINUX_EQUIVALENT_CREDITS_PER_MINUTE,
               "unit": "minute", "note": "Linux 等效 · 10 点/分钟 · 已扣除预留"}
    return {"status": "estimated", "free_only": True, "observed_at": snapshot["through"],
            "dimensions": [{"name": "circleci_credits", "label": "CircleCI 免费额度",
                            "scope": "provider", "spec_ids": list(SHAPES), "unit": "credit",
                            "limit": FREE_CREDITS, "used": charge + pending, "remaining": remaining,
                            "reset_at": reset.isoformat(),
                            "billed_credits": charge, "pending_credits": pending, "reserved_credits": reserved,
                            "display": display}]}


class BillingBaseline:
    def __init__(self, store, download=download_report, now=lambda: datetime.now(timezone.utc)):
        self.store, self.download, self.now = store, download, now
        self.lock = asyncio.Lock()

    async def save(self, state):
        await self.store.sdk.storage_insert(STATE_ID, "billing_baseline", state, upsert=True)

    async def update(self, client, org_id):
        async with self.lock:
            now = self.now().replace(microsecond=0)
            cycle, _ = calendar_month(now)
            day = now.date().isoformat()
            data = await self.store.read_one(STATE_ID) or {}
            if data.get("org") != org_id or data.get("cycle") != cycle.isoformat():
                data = {"org": org_id, "cycle": cycle.isoformat()}
            request = data.get("request")
            if request and request.get("job"):
                # Resume the original report after an application restart.
                try:
                    current = await client.get_usage_export(org_id, request["job"])
                    if current.get("phase") == "ended":
                        if current.get("outcome") == "succeeded":
                            resources = await self.store.load_resources()
                            local = {row.get("circleci_run", {}).get("job_uuid") for row in resources.values()}
                            urls = current.get("download_urls")
                            if not isinstance(urls, list) or not all(isinstance(u, str) for u in urls):
                                raise ValueError("Invalid CircleCI export file list")
                            if not urls:
                                raise ValueError("CircleCI usage report has no data files")
                            # Download every CSV before replacing the baseline.
                            parts, bytes_read = [], 0
                            for url in urls:
                                part = await asyncio.to_thread(self.download, url)
                                bytes_read += len(part)
                                if bytes_read > MAX_REPORT:
                                    raise ValueError("Combined CircleCI report exceeds size bound")
                                parts.append(part)
                            used, matched = parse_parts(parts, org_id, local)
                            data["snapshot"] = {"org_id": org_id, "cycle": cycle.isoformat(), "through": request["through"],
                                                "used": used, "billed_jobs": matched}
                        request.pop("job", None)
                        await self.save(data)
                except (CircleCiApiError, InvalidOperation, TypeError, ValueError, OSError, StorageReadError) as exc:
                    # Keep the prior accepted baseline. Unknown data never replenishes supply.
                    diagnostic = {"kind": type(exc).__name__, "status": getattr(exc, "status_code", getattr(exc, "code", None))}
                    if data.get("last_error") != diagnostic:
                        data["last_error"] = diagnostic
                        await self.save(data)
                    if request.get("day") != day:
                        request.pop("job", None)
                        await self.save(data)
                if request.get("job"):
                    return data.get("snapshot")
            if not request or request.get("day") != day:
                request = {"day": day, "through": now.isoformat()}
                data["request"] = request
                await self.save(data)  # One export request per UTC day, including lost acknowledgments.
                try:
                    request["job"] = await client.create_usage_export(org_id, cycle, now)
                    await self.save(data)
                except CircleCiApiError:
                    pass
            return data.get("snapshot")
