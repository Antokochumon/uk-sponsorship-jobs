"""Local website/API for the JobSpy UK job collector."""
from __future__ import annotations

import os
import re
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import requests
from dotenv import load_dotenv
from flask import Flask, jsonify, request, send_from_directory, session
from flask_cors import CORS
from werkzeug.security import check_password_hash

from apps_script_import import AppsScriptClient, AppsScriptImportError
from collect_jobs import CollectorConfig, canonical_url, collect_jobs
from job_search import _employer_key, search_live_jobs, sponsorship_evidence

BACKEND_DIR = Path(__file__).resolve().parent
ROOT = BACKEND_DIR.parent
FRONTEND_ROOT = ROOT / "frontend"

# Explicitly load backend/.env
load_dotenv(BACKEND_DIR / ".env", override=True)

APPS_SCRIPT_URL = os.getenv("APPS_SCRIPT_URL", "").strip()
APP_SCRIPT_READ_URL = os.getenv("APPS_SCRIPT_READ_URL", APPS_SCRIPT_URL).strip()
APP_SCRIPT_IMPORT_URL = os.getenv("APPS_SCRIPT_IMPORT_URL", APPS_SCRIPT_URL).strip()
JOBSPY_IMPORT_TOKEN = os.getenv("JOBSPY_IMPORT_TOKEN", "").strip()

ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "admin").strip() or "admin"
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "").strip()
ADMIN_PASSWORD_HASH = os.getenv("ADMIN_PASSWORD_HASH", "").strip()
SECRET_KEY = os.getenv("SECRET_KEY", "").strip()

ALLOWED_ORIGINS = [
    item.strip().rstrip("/")
    for item in os.getenv(
        "ALLOWED_ORIGINS",
        "https://sponsorshipjobuk.co.uk,https://www.sponsorshipjobuk.co.uk",
    ).split(",")
    if item.strip()
]
SESSION_COOKIE_SECURE = os.getenv("SESSION_COOKIE_SECURE", "1").strip().lower() in {
    "1",
    "true",
    "yes",
}

try:
    IMPORT_BATCH_SIZE = min(200, max(1, int(os.getenv("IMPORT_BATCH_SIZE", "50"))))
except ValueError:
    IMPORT_BATCH_SIZE = 50

collection_lock = threading.Lock()
stop_collection_event = threading.Event()
import_test_verified = True
admin_sessions: dict[str, float] = {}
login_failures: dict[str, list[float]] = {}

collection_state: dict[str, Any] = {
    "running": False,
    "phase": "idle",
    "logs": [],
    "result": None,
    "startedAt": None,
    "finishedAt": None,
    "elapsedSeconds": 0.0,
    "progressPercent": 0,
    "collectedJobs": 0,
    "targetMaxJobs": 2000,
    "targetVerifiedJobs": 100,
    "verifiedJobs": 0,
    "currentSource": "",
    "_startMonotonic": None,
}

schedule_state: dict[str, Any] = {
    "hours": None,
    "nextRun": None,
}

try:
    SHEET_CACHE_SECONDS = max(30, int(os.getenv("SHEET_CACHE_SECONDS", "300")))
except ValueError:
    SHEET_CACHE_SECONDS = 300

_sheet_cache_lock = threading.Lock()
_sheet_cache: dict[str, dict[str, Any]] = {}
_sheet_cache_refreshing: set[str] = set()
_sheet_cache_events: dict[str, threading.Event] = {}
_sheet_cache_errors: dict[str, tuple[float, str, int]] = {}
_sheet_cache_retry_after = 15.0


def _fetch_sheet_payload(
    cache_key: str, action: str | None, required_array: str
) -> None:
    """Fetch and validate one public sheet feed, retaining the last good copy."""
    params: dict[str, Any] = {"_": int(time.time() * 1000)}
    if action:
        params["action"] = action
    try:
        if not APP_SCRIPT_READ_URL:
            raise RuntimeError("The Google Sheets feed is not configured.")
        response = requests.get(
            APP_SCRIPT_READ_URL,
            params=params,
            headers={"Accept": "application/json"},
            timeout=(15, 120),
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(
            payload.get(required_array), list
        ):
            raise ValueError(
                f"Apps Script feed does not contain a {required_array} array."
            )
        with _sheet_cache_lock:
            _sheet_cache[cache_key] = {
                "payload": payload,
                "cached_at": time.monotonic(),
            }
            _sheet_cache_errors.pop(cache_key, None)
    except requests.Timeout:
        failed_at = time.monotonic()
        with _sheet_cache_lock:
            _sheet_cache_errors[cache_key] = (
                failed_at,
                "The Google Sheets feed timed out.",
                502,
            )
    except requests.RequestException:
        failed_at = time.monotonic()
        with _sheet_cache_lock:
            _sheet_cache_errors[cache_key] = (
                failed_at,
                "The Google Sheets feed is temporarily unavailable.",
                502,
            )
    except (ValueError, RuntimeError) as exc:
        failed_at = time.monotonic()
        with _sheet_cache_lock:
            _sheet_cache_errors[cache_key] = (
                failed_at,
                str(exc) or "Apps Script feed did not return valid data.",
                503 if isinstance(exc, RuntimeError) else 502,
            )
    finally:
        with _sheet_cache_lock:
            _sheet_cache_refreshing.discard(cache_key)
            event = _sheet_cache_events.pop(cache_key, None)
        if event:
            event.set()


def _get_sheet_payload(
    cache_key: str, action: str | None, required_array: str
) -> tuple[dict[str, Any] | None, str | None, int]:
    """Return a cached feed; coalesce cold requests and refresh stale data safely."""
    now = time.monotonic()
    with _sheet_cache_lock:
        entry = _sheet_cache.get(cache_key)
        if entry and now - entry["cached_at"] < SHEET_CACHE_SECONDS:
            return (entry["payload"], None, 200)

        has_stale = entry is not None
        error = _sheet_cache_errors.get(cache_key)
        if (
            has_stale
            and error
            and now - error[0] < _sheet_cache_retry_after
        ):
            return (entry["payload"], None, 200)

        owner = cache_key not in _sheet_cache_refreshing
        event = _sheet_cache_events.get(cache_key)
        if owner:
            _sheet_cache_refreshing.add(cache_key)
            event = threading.Event()
            _sheet_cache_events[cache_key] = event

    if owner:
        threading.Thread(
            target=_fetch_sheet_payload,
            args=(cache_key, action, required_array),
            name=f"sheet-cache-{cache_key}-refresh",
            daemon=True,
        ).start()

    if has_stale and entry:
        return (entry["payload"], None, 200)

    if event:
        event.wait(timeout=125)

    with _sheet_cache_lock:
        entry = _sheet_cache.get(cache_key)
        if entry:
            return (entry["payload"], None, 200)
        error = _sheet_cache_errors.get(cache_key)
        if error:
            return (None, error[1], error[2])
    return (None, "The Google Sheets feed is temporarily unavailable.", 502)


def _invalidate_sheet_cache(*keys: str) -> None:
    """Invalidate after an admin write so the next public request fetches updates."""
    with _sheet_cache_lock:
        selected = keys or tuple(_sheet_cache.keys())
        for key in selected:
            _sheet_cache.pop(key, None)
            _sheet_cache_errors.pop(key, None)


def _sheet_cache_refresh_loop() -> None:
    """Refresh previously loaded feeds while the web process is awake."""
    feed_specs = {
        "jobs": (None, "jobs"),
        "sponsors": ("sponsors", "companies"),
    }
    while True:
        time.sleep(15)
        if not APP_SCRIPT_READ_URL:
            continue
        now = time.monotonic()
        with _sheet_cache_lock:
            due_keys = [
                key
                for key, entry in _sheet_cache.items()
                if now - entry.get("cached_at", 0) >= SHEET_CACHE_SECONDS
                and key not in _sheet_cache_refreshing
            ]
        for key in due_keys:
            if key in feed_specs:
                action, required_array = feed_specs[key]
                _get_sheet_payload(key, action, required_array)


app = Flask(__name__, static_folder=str(FRONTEND_ROOT), static_url_path="")
app.json.sort_keys = False

CORS(
    app,
    resources={
        r"/api/*": {
            "origins": ALLOWED_ORIGINS,
            "supports_credentials": True,
            "allow_headers": ["Content-Type", "Accept", "X-CSRF-Token"],
            "methods": ["GET", "POST", "OPTIONS"],
        }
    },
)

app.config.update(
    MAX_CONTENT_LENGTH=1048576,
    SECRET_KEY=SECRET_KEY,
    SESSION_COOKIE_NAME="jobapi_session",
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SECURE=False,
    SESSION_COOKIE_SAMESITE="Lax",
)


@app.after_request
def security_headers(response):
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "no-referrer")
    response.headers.setdefault("Permissions-Policy", "geolocation=(self)")
    response.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
        "font-src 'self' https://fonts.gstatic.com; "
        "connect-src 'self' http://127.0.0.1:5001 http://localhost:5001 https://api.postcodes.io; "
        "img-src 'self' data:; "
        "base-uri 'self'; "
        "frame-ancestors 'none'; "
        "form-action 'self'",
    )
    if request.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
        origin = request.headers.get("Origin", "").rstrip("/")
        if origin in ALLOWED_ORIGINS:
            response.headers["Access-Control-Allow-Origin"] = origin
            response.headers["Access-Control-Allow-Credentials"] = "true"
            response.headers["Access-Control-Allow-Headers"] = (
                "Content-Type, Accept, X-CSRF-Token"
            )
            response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
            response.headers["Vary"] = "Origin"
    return response


def _get_active_token() -> str:
    """Return active CSRF/session token from cookie session or X-CSRF-Token header."""
    header_token = str(request.headers.get("X-CSRF-Token") or "").strip()
    if header_token and header_token in admin_sessions:
        if time.time() - admin_sessions[header_token] < 86400:
            return header_token
        admin_sessions.pop(header_token, None)
    session_token = str(session.get("csrf_token") or "").strip()
    if session.get("admin_authenticated") and session_token:
        admin_sessions[session_token] = time.time()
        return session_token
    return ""


def _admin_authenticated() -> bool:
    return bool(session.get("admin_authenticated") or _get_active_token())


def _csrf_valid() -> bool:
    provided = str(request.headers.get("X-CSRF-Token") or "").strip()
    expected = str(session.get("csrf_token") or "").strip()
    if expected and provided and secrets.compare_digest(expected, provided):
        return True
    if provided and provided in admin_sessions:
        return True
    return False


def _admin_required():
    if not SECRET_KEY or not (ADMIN_PASSWORD_HASH or ADMIN_PASSWORD):
        return (
            jsonify({"error": "Admin authentication is not configured on the backend."}),
            503,
        )
    if not _admin_authenticated():
        return (jsonify({"error": "Admin authentication required."}), 401)
    if request.method in {"POST", "PUT", "PATCH", "DELETE"} and not _csrf_valid():
        return (jsonify({"error": "A valid CSRF token is required."}), 403)
    return None


COLLECTION_CATEGORIES = {
    "all": "All jobs",
    "licensed_sponsors_offering_sponsorship": "Licensed sponsors offering sponsorship",
    "no_sponsorship_mentioned": "Jobs with no sponsorship mentioned",
}


def _filter_collection_category(
    jobs: list[dict[str, Any]], category: str
) -> list[dict[str, Any]]:
    """Filter collected vacancies using the selected admin category."""
    if category == "all":
        return jobs

    if category == "no_sponsorship_mentioned":
        return [
            job
            for job in jobs
            if sponsorship_evidence(str(job.get("description", "")))[1]
            == "Sponsorship not stated"
        ]

    if category == "licensed_sponsors_offering_sponsorship":
        payload, error, status = _get_sheet_payload("sponsors", "sponsors", "companies")
        if not payload:
            raise RuntimeError(
                error or f"Unable to load the licensed sponsor register (HTTP {status})."
            )
        sponsor_names: dict[str, str] = {}
        for row in payload.get("companies", []):
            if not isinstance(row, dict):
                continue
            registered_name = str(row.get("employerName", "")).strip()
            key = _employer_key(registered_name)
            if key:
                sponsor_names[key] = registered_name
        if not sponsor_names:
            raise RuntimeError(
                "The licensed sponsor register returned no company names; no jobs were imported."
            )

        def find_registered_employer(employer_name: str) -> str:
            key = _employer_key(employer_name)
            if not key:
                return ""
            variants = [key]
            without_uk = re.sub(r"\b(?:uk|united kingdom)\b", " ", key)
            without_uk = re.sub(r"\s+", " ", without_uk).strip()
            if without_uk and without_uk not in variants:
                variants.append(without_uk)
            for candidate in variants:
                if candidate in sponsor_names:
                    return sponsor_names[candidate]
            return ""

        matches = []
        for job in jobs:
            employer_raw = str(job.get("employer", "")).strip()
            registered_name = find_registered_employer(employer_raw)
            description = str(job.get("description", ""))
            evidence, evidence_status = sponsorship_evidence(description)
            if registered_name and evidence_status == "Sponsorship confirmed":
                job["sponsorRegisterMatch"] = f"Matched: {registered_name}"
                job["sponsorshipStatus"] = "Sponsorship confirmed"
                job["sponsorshipEvidence"] = evidence
                matches.append(job)

        return matches

    raise ValueError("Choose a valid job category.")


def _run_collection(
    max_jobs: int | None = None,
    lock_acquired: bool = False,
    days: int = 28,
    category: str = "all",
    target_verified_jobs: int = 100,
) -> None:
    """Repeat distinct search rounds until the verified target is met or stopped."""
    if not lock_acquired and not collection_lock.acquire(blocking=False):
        return
    stop_collection_event.clear()
    start_mono = time.monotonic()
    target_limit = min(max(1, int(max_jobs or 500)), 2000)
    verified_target = min(max(1, int(target_verified_jobs or 100)), 2000)
    category_label = COLLECTION_CATEGORIES.get(category, category)
    collection_state.update({
        "running": True, "phase": "collecting", "logs": [
            f"Collection started: verified target {verified_target}; raw-job cap {target_limit} per search round."
        ], "result": None, "startedAt": datetime.now(timezone.utc).isoformat(),
        "finishedAt": None, "elapsedSeconds": 0.0, "progressPercent": 3,
        "collectedJobs": 0, "targetMaxJobs": target_limit,
        "targetVerifiedJobs": verified_target, "verifiedJobs": 0,
        "currentSource": "Preparing search rounds...", "_startMonotonic": start_mono,
    })

    focused_terms = [
        '"visa sponsorship available" jobs', '"we can sponsor" jobs UK',
        '"skilled worker sponsorship" vacancies', '"certificate of sponsorship" jobs',
        '"sponsorship is available" recruitment', '"visa sponsorship will be considered" jobs',
        '"eligible for visa sponsorship" jobs', '"Skilled Worker visa" employer vacancies',
        '"CoS available" jobs UK', '"sponsorship offered" UK vacancies',
        '"right to work" "visa sponsorship" jobs',
        '"visa sponsorship" care assistant OR nurse',
        '"visa sponsorship" support worker OR healthcare assistant',
        '"visa sponsorship" engineer OR developer OR analyst',
        '"visa sponsorship" chef OR hospitality OR warehouse',
        '"visa sponsorship available" care worker UK vacancies',
        '"visa sponsorship available" registered nurse UK jobs',
        '"visa sponsorship available" healthcare assistant UK jobs',
        '"visa sponsorship available" support worker UK jobs',
        '"visa sponsorship available" software engineer UK jobs',
        '"visa sponsorship available" data analyst UK vacancies',
        '"we offer visa sponsorship" UK vacancies',
        '"we can provide visa sponsorship" UK jobs',
        '"visa sponsorship will be provided" UK vacancies',
        '"sponsorship will be provided" UK jobs',
        '"Skilled Worker visa sponsorship is available" UK jobs',
        '"Certificate of Sponsorship will be provided" UK vacancies',
    ]
    raw_by_key: dict[str, dict[str, Any]] = {}
    searches = duplicates = 0
    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    import_counts = {k: 0 for k in ("submitted", "received", "inserted", "updated", "duplicates", "rejected", "imported", "verifiedAdded", "alreadyVerified")}
    import_errors: list[dict[str, Any]] = []
    verified_saved = 0
    counted_verified_urls: set[str] = set()
    rounds = 0
    stopped_by_user = False

    try:
        base = CollectorConfig.from_env_with_max_age(days)
        terms = list(dict.fromkeys([*base.search_terms, *focused_terms]))
        collection_state["logs"].append(
            f"Search plan: {len(terms)} distinct search terms across {len(base.locations)} UK locations and {len(base.sites)} configured sources."
        )
        client = _apps_script_client()
        if not client.configured:
            raise AppsScriptImportError("Apps Script import is not configured.")

        while verified_saved < verified_target:
            if stop_collection_event.is_set():
                stopped_by_user = True
                collection_state["logs"].append("Stop signal received. Halting search rounds immediately.")
                break

            raw_remaining = target_limit
            verified_remaining = verified_target - verified_saved
            if rounds >= len(terms):
                collection_state["logs"].append("All configured search terms have been tried.")
                break

            term = terms[rounds]
            rounds += 1
            round_config = CollectorConfig(
                search_terms=[term], locations=list(base.locations), sites=list(base.sites),
                results_per_search=min(20, max(1, base.results_per_search)),
                max_searches_per_run=max(1, len(base.locations)),
                max_age_days=base.max_age_days,
                request_delay_seconds=base.request_delay_seconds,
            )
            collection_state.update({
                "phase": "collecting", "currentSource": f"Round {rounds}: {term}",
                "progressPercent": min(75, 5 + rounds * 3),
            })
            collection_state["logs"].append(
                f"Round {rounds}: searching {len(round_config.sites)} sources across {len(round_config.locations)} UK locations; {raw_remaining} raw jobs this round and {verified_remaining} verified jobs remaining."
            )

            def progress(info: dict[str, Any]) -> None:
                elapsed = round(time.monotonic() - start_mono, 1)
                done = int(info.get("completedSearches") or 0)
                total = max(1, int(info.get("totalSearches") or 1))
                collection_state.update({
                    "elapsedSeconds": elapsed,
                    "progressPercent": min(75, 5 + (rounds - 1) * 3 + int(done / total * 3)),
                    "collectedJobs": len(raw_by_key) + int(info.get("collectedJobs") or 0),
                    "currentSource": f"Round {rounds}: {info.get('currentSource') or 'searching'}",
                })

            result = collect_jobs(
                config=round_config, fetch_description=(category != "all"),
                max_jobs=raw_remaining, progress_callback=progress,
            )
            searches += result.searches
            duplicates += result.duplicate_count
            errors.extend(result.errors)
            warnings.extend(result.warnings)

            if stop_collection_event.is_set():
                stopped_by_user = True
                collection_state["logs"].append("Stop signal received after scrape round. Skipping import.")
                break

            new_jobs: list[dict[str, Any]] = []
            enriched_jobs = 0
            for job in result.jobs:
                key = canonical_url(str(job.get("sourceUrl") or "")) or str(job.get("id") or "")
                if not key:
                    continue
                previous = raw_by_key.get(key)
                if previous is None:
                    raw_by_key[key] = job
                    new_jobs.append(job)
                    continue

                old_description = str(previous.get("description") or "")
                new_description = str(job.get("description") or "")
                old_evidence = sponsorship_evidence(old_description)[1]
                new_evidence = sponsorship_evidence(new_description)[1]
                if (
                    len(new_description) > len(old_description)
                    or (new_evidence == "Sponsorship confirmed" and old_evidence != "Sponsorship confirmed")
                ):
                    previous.update(job)
                    new_jobs.append(previous)
                    enriched_jobs += 1

            collection_state["collectedJobs"] = len(raw_by_key)
            collection_state["logs"].append(
                f"Round {rounds}: {len(new_jobs) - enriched_jobs} new unique raw jobs and {enriched_jobs} enriched repeat listings; cumulative unique raw jobs {len(raw_by_key)} (per-round raw cap {target_limit})."
            )

            matches = _filter_collection_category(new_jobs, category)
            collection_state["logs"].append(
                f"Round {rounds}: {len(matches)} passed '{category_label}' verification; saved target progress {verified_saved}/{verified_target}."
            )
            if matches:
                if stop_collection_event.is_set():
                    stopped_by_user = True
                    collection_state["logs"].append("Stop signal received before Google Sheets import.")
                    break

                collection_state.update({
                    "phase": "importing", "currentSource": f"Importing round {rounds}",
                    "progressPercent": min(90, 75 + rounds),
                })
                imported = client.import_jobs(
                    matches,
                    batch_size=IMPORT_BATCH_SIZE,
                    category=category,
                )
                _invalidate_sheet_cache("jobs")
                counts = imported.get("counts", {}) or {}
                for name in import_counts:
                    import_counts[name] += int(counts.get(name, 0) or 0)
                import_errors.extend(imported.get("errors", []) or [])
                if not imported.get("verificationSupported", False):
                    raise AppsScriptImportError(
                        "The Google Apps Script importer is outdated. Deploy the supplied updated JobySpyImport.gs before running the verified-job target."
                    )
                newly_verified_urls = imported.get("verifiedAddedUrls", []) or []
                newly_verified_keys = {
                    canonical_url(str(url)) for url in newly_verified_urls
                    if canonical_url(str(url))
                }
                newly_verified_keys -= counted_verified_urls
                counted_verified_urls.update(newly_verified_keys)
                saved = len(newly_verified_keys)
                verified_saved += saved
                collection_state["verifiedJobs"] = verified_saved
                collection_state["progressPercent"] = min(95, 75 + int(20 * verified_saved / max(1, verified_target)))
                collection_state["logs"].append(
                    f"Round {rounds} import: {saved} newly verified unique jobs; {counts.get('inserted', 0)} inserted, {counts.get('updated', 0)} updated, {counts.get('alreadyVerified', 0)} already verified, {counts.get('duplicates', 0)} duplicates, {counts.get('rejected', 0)} rejected. Target progress {verified_saved}/{verified_target}."
                )

            if not new_jobs:
                collection_state["logs"].append(
                    "This search term returned no new unique jobs; trying the next distinct search term."
                )

        reached = verified_saved >= verified_target
        if stopped_by_user:
            ending = f"STOPPED BY USER: Collection terminated early. Verified jobs saved {verified_saved}/{verified_target}."
        elif reached:
            ending = f"SUCCESS: verified target reached ({verified_saved}/{verified_target})."
        else:
            ending = f"All configured search rounds exhausted; verified jobs saved {verified_saved}/{verified_target}; cumulative unique raw jobs collected {len(raw_by_key)} (per-round raw cap {target_limit})."
        collection_state["logs"].append(ending)
        elapsed = round(time.monotonic() - start_mono, 1)
        summary = {
            "jobs": list(raw_by_key.values()),
            "counts": {"collected": len(raw_by_key), "searches": searches, "duplicates": duplicates, "errors": len(errors)},
            "errors": errors, "warnings": warnings, "rounds": rounds,
            "rawLimit": target_limit, "rawPerRoundLimit": target_limit,
            "cumulativeRawJobs": len(raw_by_key), "verifiedTarget": verified_target,
            "verifiedSaved": verified_saved, "targetReached": reached,
            "stopped": stopped_by_user,
            "import": {"confirmed": bool(import_counts["imported"] > 0 or import_counts["duplicates"] > 0), "counts": import_counts,
                       "verifiedSaved": verified_saved, "errors": import_errors},
        }
        collection_state.update({
            "phase": "stopped" if stopped_by_user else "complete",
            "result": summary, "verifiedJobs": verified_saved,
            "targetVerifiedJobs": verified_target, "running": False,
            "progressPercent": 100, "elapsedSeconds": elapsed,
            "currentSource": "Stopped" if stopped_by_user else "Complete",
            "finishedAt": datetime.now(timezone.utc).isoformat(),
        })
    except Exception as exc:
        app.logger.exception("Collection stopped after an error")
        elapsed = round(time.monotonic() - start_mono, 1)
        error_message = str(exc) or "Collection failed."
        collection_state["logs"].append(
            f"Collection stopped after {elapsed}s: {error_message}. "
            f"Previously imported jobs remain saved: {verified_saved}/{verified_target}."
        )
        partial_summary = {
            "jobs": list(raw_by_key.values()),
            "counts": {
                "collected": len(raw_by_key),
                "searches": searches,
                "duplicates": duplicates,
                "errors": len(errors) + 1,
            },
            "errors": errors + [{"error": error_message}],
            "warnings": warnings,
            "rounds": rounds,
            "rawLimit": target_limit,
            "rawPerRoundLimit": target_limit,
            "cumulativeRawJobs": len(raw_by_key),
            "verifiedTarget": verified_target,
            "verifiedSaved": verified_saved,
            "targetReached": verified_saved >= verified_target,
            "partial": True,
            "import": {
                "confirmed": bool(import_counts["imported"] > 0 or import_counts["duplicates"] > 0),
                "counts": import_counts,
                "verifiedSaved": verified_saved,
                "errors": import_errors,
            },
        }
        collection_state.update({
            "phase": "partial" if verified_saved > 0 else "failed",
            "result": partial_summary,
            "verifiedJobs": verified_saved,
            "targetVerifiedJobs": verified_target,
            "running": False,
            "elapsedSeconds": elapsed,
            "currentSource": "Stopped with partial results",
            "finishedAt": datetime.now(timezone.utc).isoformat(),
        })
    finally:
        stop_collection_event.clear()
        collection_lock.release()


def _apps_script_client() -> AppsScriptClient:
    return AppsScriptClient(
        APP_SCRIPT_IMPORT_URL, APP_SCRIPT_READ_URL, JOBSPY_IMPORT_TOKEN
    )


def _request_is_same_origin() -> bool:
    origin = request.headers.get("Origin", "")
    if not origin:
        return True
    return urlsplit(origin).netloc.lower() == request.host.lower()


@app.get("/")
def index():
    return send_from_directory(FRONTEND_ROOT, "index.html")


@app.get("/admin")
@app.get("/admin.html")
def admin_page():
    return send_from_directory(FRONTEND_ROOT, "admin.html")


@app.get("/licensed-sponsors.html")
def licensed_sponsors_page():
    return send_from_directory(FRONTEND_ROOT, "licensed-sponsors.html")


@app.route("/api/<path:unused>", methods=["OPTIONS"])
def api_options(unused: str):
    return ("", 204)


@app.post("/api/admin/login")
def admin_login():
    if not SECRET_KEY or not (ADMIN_PASSWORD_HASH or ADMIN_PASSWORD):
        return (
            jsonify({"error": "Admin authentication is not configured on the backend."}),
            503,
        )
    payload = request.get_json(silent=True) or {}
    username = str(payload.get("username") or "").strip()
    password = str(payload.get("password") or "").strip()
    now = time.time()
    client_key = request.remote_addr or "unknown"
    attempts = [
        stamp for stamp in login_failures.get(client_key, []) if now - stamp < 900
    ]
    login_failures[client_key] = attempts
    if len(attempts) >= 10:
        return (
            jsonify({"error": "Too many sign-in attempts. Try again later."}),
            429,
        )
    try:
        password_ok = (
            check_password_hash(ADMIN_PASSWORD_HASH, password)
            if ADMIN_PASSWORD_HASH
            else secrets.compare_digest(password, ADMIN_PASSWORD)
        )
    except (ValueError, TypeError):
        password_ok = False

    if not (
        secrets.compare_digest(username, ADMIN_USERNAME) and password_ok
    ):
        attempts.append(now)
        login_failures[client_key] = attempts
        return (jsonify({"error": "Invalid admin credentials."}), 401)

    login_failures.pop(client_key, None)
    session.clear()
    token = secrets.token_urlsafe(32)
    session["admin_authenticated"] = True
    session["csrf_token"] = token
    session.permanent = False
    admin_sessions[token] = time.time()
    return jsonify({"authenticated": True, "csrfToken": token})


@app.post("/api/admin/logout")
def admin_logout():
    denied = _admin_required()
    if denied:
        return denied
    token = _get_active_token()
    if token:
        admin_sessions.pop(token, None)
    session.clear()
    return jsonify({"authenticated": False})


@app.get("/api/admin/status")
def admin_status():
    denied = _admin_required()
    if denied:
        return denied
    if collection_state.get("running") and collection_state.get("_startMonotonic"):
        collection_state["elapsedSeconds"] = round(
            time.monotonic() - collection_state["_startMonotonic"], 1
        )
    public_collection = {
        k: v for k, v in collection_state.items() if not k.startswith("_")
    }
    active_token = _get_active_token() or session.get("csrf_token", "")
    return jsonify(
        {
            "authenticated": True,
            "csrfToken": active_token,
            "collection": public_collection,
            "schedule": schedule_state,
        }
    )


@app.get("/api/admin/stats")
def admin_stats():
    denied = _admin_required()
    if denied:
        return denied
    try:
        return jsonify(_apps_script_client().admin_action("getStats"))
    except AppsScriptImportError as exc:
        try:
            response = requests.get(
                APP_SCRIPT_READ_URL,
                params={"_": int(time.time() * 1000)},
                timeout=(15, 120),
            )
            response.raise_for_status()
            feed = response.json()
            jobs = feed.get("jobs") if isinstance(feed, dict) else None
            if not isinstance(jobs, list):
                raise ValueError("Apps Script feed did not contain jobs.")
            stats = {
                "storedJobs": len(jobs),
                "recentJobs": len(jobs),
                "licensedSponsorJobs": 0,
                "advertEvidenceJobs": 0,
                "verifiedJobs": 0,
                "unavailableJobs": 0,
                "licensedSponsors": int(
                    (feed.get("sponsorRegister") or {}).get("rowCount") or 0
                ),
            }
            for job in jobs:
                match = str(job.get("sponsorRegisterMatch") or "").lower().startswith("matched:")
                status = str(job.get("sponsorshipStatus") or "").lower()
                evidence = str(job.get("sponsorshipEvidence") or "").lower()
                unavailable = "unavailable" in status or "no sponsorship offered" in evidence
                positive = sponsorship_evidence(str(job.get("description") or ""))[1] == "Sponsorship confirmed"
                if match:
                    stats["licensedSponsorJobs"] += 1
                if positive and not unavailable:
                    stats["advertEvidenceJobs"] += 1
                if match and positive and not unavailable:
                    stats["verifiedJobs"] += 1
                if unavailable:
                    stats["unavailableJobs"] += 1
            return jsonify(
                {
                    "ok": True,
                    "stats": stats,
                    "fallback": True,
                    "maintenanceWarning": str(exc),
                }
            )
        except (
            requests.RequestException,
            ValueError,
            TypeError,
            AttributeError,
        ) as fallback_error:
            return (
                jsonify(
                    {
                        "error": f"Dashboard statistics unavailable. Deploy the updated JobSpyImport.gs. {fallback_error}"
                    }
                ),
                502,
            )


@app.post("/api/admin/refresh-sponsors")
def admin_refresh_sponsors():
    denied = _admin_required()
    if denied:
        return denied
    if not collection_lock.acquire(blocking=False):
        return (
            jsonify({"error": "Another sheet operation is already in progress."}),
            409,
        )
    try:
        result = _apps_script_client().admin_action("refreshSponsors")
        _invalidate_sheet_cache("jobs", "sponsors")
        return jsonify(result)
    except AppsScriptImportError as exc:
        return (jsonify({"error": str(exc)}), 502)
    finally:
        collection_lock.release()


def _parse_job_date(date_str: str) -> datetime | None:
    """Parse common date formats stored in Google Sheets."""
    clean = (date_str or "").strip()
    if not clean:
        return None
    try:
        if "T" in clean:
            return datetime.fromisoformat(clean.replace("Z", "+00:00"))
        for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d"):
            try:
                return datetime.strptime(clean[:10], fmt).replace(tzinfo=timezone.utc)
            except ValueError:
                continue
    except Exception:
        return None
    return None


@app.post("/api/admin/delete")
def admin_delete():
    denied = _admin_required()
    if denied:
        return denied
    payload = request.get_json(silent=True) or {}
    mode = str(payload.get("mode") or "").strip().lower()
    if mode not in {"one", "all", "old"}:
        return (jsonify({"error": "Delete mode must be one, old, or all."}), 400)
    if mode == "all" and payload.get("confirm") is not True:
        return (
            jsonify({"error": "Delete-all requires explicit confirmation."}),
            400,
        )
    job_id = str(payload.get("id") or "").strip()
    if mode == "one" and not job_id:
        return (jsonify({"error": "A job ID is required."}), 400)

    days = 30
    if mode == "old":
        try:
            days = max(1, min(3650, int(payload.get("days") or 30)))
        except (TypeError, ValueError):
            return (jsonify({"error": "Days must be a valid whole number."}), 400)

    if not collection_lock.acquire(blocking=False):
        return (
            jsonify({"error": "Another sheet operation is already in progress."}),
            409,
        )

    try:
        client = _apps_script_client()
        if mode in {"one", "all"}:
            result = client.admin_action(
                "deleteJobs",
                {"mode": mode, "id": job_id, "confirm": payload.get("confirm") is True},
            )
            _invalidate_sheet_cache("jobs", "sponsors")
            return jsonify(result)

        # mode == "old": First try native Apps Script deleteOldJobs if supported,
        # otherwise fetch existing jobs, identify expired ones, and delete by ID.
        try:
            result = client.admin_action("deleteJobs", {"mode": "old", "days": days})
            _invalidate_sheet_cache("jobs", "sponsors")
            return jsonify(result)
        except AppsScriptImportError:
            pass

        jobs_list = client.read_jobs()
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        old_ids: list[str] = []

        for job in jobs_list:
            if not isinstance(job, dict):
                continue
            jid = str(job.get("id") or "").strip()
            if not jid:
                continue
            parsed_dt = _parse_job_date(str(job.get("date") or ""))
            if parsed_dt is not None and parsed_dt < cutoff:
                old_ids.append(jid)

        deleted_count = 0
        for oid in old_ids:
            try:
                client.admin_action("deleteJobs", {"mode": "one", "id": oid})
                deleted_count += 1
            except AppsScriptImportError:
                continue

        _invalidate_sheet_cache("jobs", "sponsors")
        return jsonify({
            "ok": True,
            "deletedCount": deleted_count,
            "matchedCount": len(old_ids),
            "days": days,
        })
    except AppsScriptImportError as exc:
        return (jsonify({"error": str(exc)}), 502)
    finally:
        collection_lock.release()


@app.post("/api/admin/collect")
def admin_collect():
    denied = _admin_required()
    if denied:
        return denied
    payload = request.get_json(silent=True) or {}
    try:
        max_jobs = max(1, min(2000, int(payload.get("maxJobs") or 500)))
    except (TypeError, ValueError):
        return (
            jsonify({"error": "Maximum jobs must be a whole number from 1 to 2000."}),
            400,
        )
    try:
        days = int(payload.get("days") or 28)
    except (TypeError, ValueError):
        return (
            jsonify({"error": "Date range must be 1, 3, 7, 14, or 28 days."}),
            400,
        )
    if days not in {1, 3, 7, 14, 28}:
        return (
            jsonify({"error": "Date range must be 1, 3, 7, 14, or 28 days."}),
            400,
        )
    category = str(payload.get("category") or "all").strip()
    try:
        verified_target = max(1, min(2000, int(payload.get("verifiedTarget") or 100)))
    except (TypeError, ValueError):
        return (jsonify({"error": "Verified job target must be a whole number from 1 to 2000."}), 400)
    if category not in COLLECTION_CATEGORIES:
        return (jsonify({"error": "Choose a valid job category."}), 400)
    if not _apps_script_client().configured:
        return (
            jsonify(
                {"error": "Configure the Apps Script import URL and backend token first."}
            ),
            503,
        )
    if collection_state.get("running") or not collection_lock.acquire(blocking=False):
        return (
            jsonify({"error": "A collection run is already in progress."}),
            409,
        )
    threading.Thread(
        target=_run_collection,
        args=(max_jobs, True, days, category, verified_target),
        daemon=True,
        name="job-collection",
    ).start()
    return (
        jsonify({"started": True, "days": days, "category": category, "maxJobs": max_jobs, "verifiedTarget": verified_target}),
        202,
    )


@app.post("/api/admin/stop")
def admin_stop():
    denied = _admin_required()
    if denied:
        return denied
    if not collection_state.get("running"):
        return jsonify({"ok": True, "message": "No collection is currently running."})
    stop_collection_event.set()
    collection_state["currentSource"] = "Stopping after current batch..."
    collection_state["logs"].append("Stop requested by admin...")
    return jsonify({"ok": True, "stopping": True})


@app.post("/api/admin/schedule")
def admin_schedule():
    denied = _admin_required()
    if denied:
        return denied
    payload = request.get_json(silent=True) or {}
    value = payload.get("hours")
    if value in (None, "", 0, "0"):
        schedule_state.update({"hours": None, "nextRun": None})
        return jsonify(schedule_state)
    try:
        hours = int(value)
    except (TypeError, ValueError):
        return (
            jsonify({"error": "Schedule must be every 1, 3, 6, 12 or 24 hours."}),
            400,
        )
    if hours not in {1, 3, 6, 12, 24}:
        return (
            jsonify({"error": "Schedule must be every 1, 3, 6, 12 or 24 hours."}),
            400,
        )
    schedule_state.update({"hours": hours, "nextRun": time.time() + hours * 3600})
    return jsonify(schedule_state)


@app.get("/api/status")
def status():
    client = _apps_script_client()
    configured = client.configured
    return jsonify(
        {
            "feedConfigured": bool(APPS_SCRIPT_URL or APP_SCRIPT_READ_URL),
            "jobSpyAvailable": True,
            "importAvailable": configured,
            "importTestVerified": bool(configured and import_test_verified),
            "importBlocker": (
                ""
                if configured and import_test_verified
                else "Configure the import URL/token, deploy JobSpyImport.gs, and pass the one-real-job import/read-back test."
            ),
        }
    )


@app.get("/api/jobs")
def jobs():
    if not APP_SCRIPT_READ_URL:
        return (jsonify({"error": "The jobs feed is not configured."}), 503)
    payload, error, status_code = _get_sheet_payload("jobs", None, "jobs")
    if payload is None:
        return (
            jsonify({"error": error or "The jobs feed is temporarily unavailable."}),
            status_code,
        )
    return jsonify(payload)


@app.get("/api/sponsors")
def sponsors():
    if not APP_SCRIPT_READ_URL:
        return (jsonify({"error": "The sponsor directory is not configured."}), 503)
    payload, error, status_code = _get_sheet_payload(
        "sponsors", "sponsors", "companies"
    )
    if payload is None:
        return (
            jsonify(
                {"error": error or "The sponsor directory is temporarily unavailable."}
            ),
            status_code,
        )
    return jsonify(payload)


@app.get("/api/search")
def search():
    query = request.args.get("query", "").strip()[:120]
    location = request.args.get("location", "").strip()[:120]
    if not query and not location and not request.args.get("latitude"):
        return (
            jsonify({"error": "Enter a job title or a UK location to search."}),
            400,
        )
    try:
        radius = int(request.args.get("radius", "10"))
        days = int(request.args.get("days", "28"))
        limit = int(request.args.get("limit", "500"))
        salary_min = (
            int(request.args["salaryMin"])
            if request.args.get("salaryMin", "").strip()
            else None
        )
        salary_max = (
            int(request.args["salaryMax"])
            if request.args.get("salaryMax", "").strip()
            else None
        )
    except ValueError:
        return (
            jsonify(
                {"error": "Radius, date range and salary filters must be whole numbers."}
            ),
            400,
        )
    if radius not in {5, 10, 25, 50, 100} or days not in {1, 3, 7, 14, 28}:
        return (
            jsonify({"error": "Choose a supported radius and posting-age range."}),
            400,
        )
    if not (1 <= limit <= 2000):
        return (
            jsonify({"error": "Live search limit must be between 1 and 2000."}),
            400,
        )
    if any(
        value is not None and not (0 <= value <= 1000000)
        for value in (salary_min, salary_max)
    ):
        return (
            jsonify({"error": "Salary filters must be between £0 and £1,000,000."}),
            400,
        )
    if (
        salary_min is not None
        and salary_max is not None
        and salary_min > salary_max
    ):
        return (
            jsonify({"error": "Minimum salary cannot exceed maximum salary."}),
            400,
        )

    job_type = request.args.get("jobType", "").strip().lower()
    if job_type not in {"", "all", "fulltime", "parttime", "contract", "temporary", "internship"}:
        return (jsonify({"error": "Choose a supported job type."}), 400)

    latitude = request.args.get("latitude", "").strip()
    longitude = request.args.get("longitude", "").strip()
    if bool(latitude) != bool(longitude):
        return (
            jsonify({"error": "Both coordinates are required for Near me search."}),
            400,
        )
    if latitude and longitude and not location:
        try:
            lat_value = float(latitude)
            lon_value = float(longitude)
            if not (-90 <= lat_value <= 90 and -180 <= lon_value <= 180):
                raise ValueError
            nearest = requests.get(
                "https://api.postcodes.io/postcodes",
                params={"lat": lat_value, "lon": lon_value, "limit": 1},
                headers={"Accept": "application/json"},
                timeout=(3, 8),
            )
            nearest.raise_for_status()
            matches = nearest.json().get("result") or []
            location = str(matches[0].get("postcode") or "").strip() if matches else ""
            if not location:
                return (
                    jsonify(
                        {
                            "error": "Could not resolve a nearby UK postcode. Enter a postcode or town instead."
                        }
                    ),
                    422,
                )
        except (ValueError, requests.RequestException):
            return (
                jsonify(
                    {"error": "Near me lookup failed. Enter a postcode or town instead."}
                ),
                502,
            )
        except (AttributeError, TypeError):
            return (
                jsonify({"error": "Near me lookup returned an invalid response."}),
                502,
            )

    if not collection_lock.acquire(blocking=False):
        return (
            jsonify(
                {
                    "error": "A live search is already running. Please wait for it to finish."
                }
            ),
            429,
        )
    try:
        payload = search_live_jobs(
            query,
            location,
            radius,
            days,
            salary_min,
            salary_max,
            "" if job_type in {"", "all"} else job_type,
            limit=limit,
        )
        if not payload["jobs"] and payload.get("errors"):
            return (
                jsonify(
                    {
                        "error": "Job sources are temporarily unavailable.",
                        **payload,
                    }
                ),
                502,
            )
        return jsonify(payload)
    except Exception as exc:
        app.logger.warning("Live job search failed (%s)", type(exc).__name__)
        return (
            jsonify(
                {
                    "error": "The live search could not be completed. Try again shortly.",
                    "jobs": [],
                }
            ),
            502,
        )
    finally:
        collection_lock.release()


@app.post("/api/import-test")
def import_test():
    global import_test_verified
    denied = _admin_required()
    if denied:
        return denied
    client = _apps_script_client()
    if not client.configured:
        return (
            jsonify(
                {
                    "confirmed": False,
                    "error": "Configure APPS_SCRIPT_URL and JOBSPY_IMPORT_TOKEN first.",
                }
            ),
            503,
        )
    if not collection_lock.acquire(blocking=False):
        return (
            jsonify(
                {
                    "confirmed": False,
                    "error": "A JobSpy collection/import is already running.",
                }
            ),
            409,
        )
    try:
        result = collect_jobs(smoke=True)
        if not result.jobs:
            import_test_verified = False
            return (
                jsonify(
                    {
                        "confirmed": False,
                        "error": "The real smoke search returned no valid dated UK listing; no test payload was sent.",
                        "collection": result.as_dict()["counts"],
                    }
                ),
                422,
            )
        test_job = result.jobs[0]
        verification = client.test_one_real_job(test_job)
        _invalidate_sheet_cache("jobs", "sponsors")
        import_test_verified = bool(verification.get("confirmed"))
        return (
            jsonify(
                {
                    "confirmed": import_test_verified,
                    "testJob": {
                        "title": test_job["title"],
                        "employer": test_job["employer"],
                        "source": test_job["source"],
                        "date": test_job["date"],
                    },
                    "collection": result.as_dict()["counts"],
                    "import": verification,
                }
            ),
            200 if import_test_verified else 502,
        )
    except (AppsScriptImportError, RuntimeError, Exception) as exc:
        import_test_verified = False
        return (
            jsonify(
                {
                    "confirmed": False,
                    "error": f"Connection test failed ({type(exc).__name__}: {exc}).",
                }
            ),
            502,
        )
    finally:
        collection_lock.release()


@app.post("/api/collect")
def collect():
    denied = _admin_required()
    if denied:
        return denied
    client = _apps_script_client()
    if not client.configured:
        return (
            jsonify(
                {"error": "Configure the Apps Script import URL and local token first."}
            ),
            503,
        )
    if not collection_lock.acquire(blocking=False):
        return (
            jsonify({"error": "A JobSpy collection/import is already running."}),
            409,
        )
    try:
        result = collect_jobs(max_jobs=2000)
    except (RuntimeError, Exception) as exc:
        collection_lock.release()
        return (
            jsonify(
                {"error": f"JobSpy collection failed ({type(exc).__name__}: {exc})."}
            ),
            502,
        )

    try:
        if not result.jobs:
            return jsonify(
                {
                    **result.as_dict(),
                    "import": {
                        "confirmed": False,
                        "counts": {
                            "submitted": 0,
                            "received": 0,
                            "inserted": 0,
                            "updated": 0,
                            "duplicates": 0,
                            "rejected": 0,
                            "imported": 0,
                        },
                        "verifiedSaved": 0,
                        "errors": [
                            {
                                "error": "No valid recent listings were collected; nothing was sent to Apps Script."
                            }
                        ],
                    },
                }
            )
        import_result = client.import_jobs(result.jobs, batch_size=IMPORT_BATCH_SIZE)
        _invalidate_sheet_cache("jobs", "sponsors")
        return (
            jsonify({**result.as_dict(), "import": import_result}),
            200 if import_result.get("confirmed") else 502,
        )
    except AppsScriptImportError as exc:
        return (
            jsonify(
                {
                    **result.as_dict(),
                    "import": {
                        "confirmed": False,
                        "counts": {
                            "submitted": len(result.jobs),
                            "received": 0,
                            "inserted": 0,
                            "updated": 0,
                            "duplicates": 0,
                            "rejected": 0,
                            "imported": 0,
                        },
                        "verifiedSaved": 0,
                        "errors": [{"error": str(exc)}],
                    },
                }
            ),
            502,
        )
    finally:
        collection_lock.release()


def _scheduler_loop() -> None:
    while True:
        time.sleep(15)
        hours = schedule_state.get("hours")
        next_run = schedule_state.get("nextRun")
        if (
            hours
            and next_run
            and time.time() >= next_run
            and not collection_state.get("running")
            and _apps_script_client().configured
            and collection_lock.acquire(blocking=False)
        ):
            schedule_state["nextRun"] = time.time() + int(hours) * 3600
            threading.Thread(
                target=_run_collection,
                args=(None, True),
                daemon=True,
                name="scheduled-collection",
            ).start()


threading.Thread(
    target=_sheet_cache_refresh_loop,
    daemon=True,
    name="sheet-cache-scheduler",
).start()

if __name__ == "__main__":
    threading.Thread(
        target=_scheduler_loop,
        daemon=True,
        name="collection-scheduler",
    ).start()
    host = os.getenv("APP_HOST", "127.0.0.1")
    port = int(os.getenv("APP_PORT", "5001"))
    app.run(host=host, port=port, debug=False)
