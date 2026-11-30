"""Collect recent UK vacancies from job boards supported by JobSpy."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, time as datetime_time, timedelta, timezone
from typing import Any, Callable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

DEFAULT_SEARCH_TERMS = [
    '"visa sponsorship" OR "skilled worker sponsorship" OR "certificate of sponsorship"',
    '("care assistant" OR "support worker" OR "healthcare assistant" OR "nurse") AND ("visa sponsorship" OR "sponsorship available")',
    '("software developer" OR "engineer" OR "data analyst" OR "accountant") AND ("visa sponsorship" OR "skilled worker")',
    '("warehouse" OR "chef" OR "hospitality" OR "teacher" OR "cleaner") AND ("visa sponsorship" OR "sponsorship")',
    "care assistant OR healthcare assistant OR care worker OR support worker OR nurse OR senior care assistant OR home care worker OR residential support worker",
    "warehouse operative OR cleaner OR customer service OR kitchen assistant OR hospitality assistant OR production operative",
    "software developer OR data analyst OR administrator OR engineer OR accountant",
    "teacher OR teaching assistant",
    '"visa sponsorship" jobs',
]

DEFAULT_LOCATIONS = [
    "England",
    "Scotland",
    "Wales",
    "Northern Ireland",
]

TRACKING_QUERY_KEYS = frozenset({"gclid", "fbclid", "mc_cid", "mc_eid"})
UK_POSTCODE = re.compile(r"\b[A-Z]{1,2}\d[A-Z\d]?\s*\d[A-Z]{2}\b", re.IGNORECASE)
NATIVE_JOBSPY_SITES = {"indeed", "glassdoor", "linkedin", "google", "zip_recruiter", "bayt", "naukri"}

# Per-source pacing prevents concurrent tasks from hammering the same job board.
_SITE_PACING_GUARD = threading.Lock()
_SITE_PACING_LOCKS: dict[str, threading.Lock] = {}
_SITE_LAST_REQUEST: dict[str, float] = {}
_SITE_COOLDOWN_UNTIL: dict[str, float] = {}


def _pace_job_board(site: str, configured_delay: float = 0.0) -> bool:
    site_key = (site or "").strip().lower()
    with _SITE_PACING_GUARD:
        site_lock = _SITE_PACING_LOCKS.setdefault(site_key, threading.Lock())

    # LinkedIn needs much slower, serialized requests. This is rate-limit
    # protection, not a proxy or access-control bypass.
    delay = max(0.0, configured_delay)
    if site_key == "linkedin":
        try:
            linkedin_delay = max(5.0, float(os.getenv("LINKEDIN_REQUEST_DELAY_SECONDS", "10")))
        except ValueError:
            linkedin_delay = 10.0
        delay = max(delay, linkedin_delay)

    with site_lock:
        now = time.monotonic()
        cooldown_until = _SITE_COOLDOWN_UNTIL.get(site_key, 0.0)
        if cooldown_until > now:
            return False
        wait_until = _SITE_LAST_REQUEST.get(site_key, 0.0) + delay
        if wait_until > now:
            time.sleep(wait_until - now)
        _SITE_LAST_REQUEST[site_key] = time.monotonic()
        return True


def _record_job_board_error(site: str, error: Exception) -> None:
    message = str(error).lower()
    if "429" in message or "too many requests" in message:
        # Pause this source for 15 minutes after an explicit rate-limit response.
        with _SITE_PACING_GUARD:
            _SITE_COOLDOWN_UNTIL[(site or "").strip().lower()] = time.monotonic() + 900


def _call_jobspy_with_retry(scrape_jobs_fn: Any, site: str, kwargs: dict[str, Any]) -> Any:
    """Retry one transient network failure; never retry an explicit rate limit."""
    for attempt in range(2):
        try:
            return scrape_jobs_fn(**kwargs)
        except Exception as exc:
            _record_job_board_error(site, exc)
            message = str(exc).lower()
            rate_limited = "429" in message or "too many requests" in message
            transient = any(
                marker in message
                for marker in (
                    "connectionerror", "connection aborted", "connection reset",
                    "name resolution", "could not resolve", "timed out",
                    "max retries exceeded", "unreachable network",
                )
            )
            if attempt == 0 and transient and not rate_limited:
                time.sleep(2.0)
                continue
            raise


@dataclass
class CollectorConfig:
    search_terms: list[str] = field(default_factory=lambda: DEFAULT_SEARCH_TERMS.copy())
    locations: list[str] = field(default_factory=lambda: DEFAULT_LOCATIONS.copy())
    sites: list[str] = field(
        default_factory=lambda: ["indeed", "glassdoor", "linkedin", "google", "totaljobs"]
    )
    results_per_search: int = 100
    max_searches_per_run: int = 40
    max_age_days: int = 28
    request_delay_seconds: float = 0.2

    @classmethod
    def from_env(cls) -> "CollectorConfig":
        return cls(
            search_terms=_csv_env("SEARCH_TERMS", DEFAULT_SEARCH_TERMS),
            locations=_csv_env("SEARCH_LOCATIONS", DEFAULT_LOCATIONS),
            sites=_csv_env(
                "JOBSPY_SITES",
                ["indeed", "glassdoor", "linkedin", "google", "totaljobs"],
            ),
            results_per_search=_int_env("RESULTS_PER_SEARCH", 100, minimum=1),
            max_searches_per_run=_int_env("MAX_SEARCHES_PER_RUN", 40, minimum=1),
            max_age_days=_int_env("MAX_AGE_DAYS", 28, minimum=1),
            request_delay_seconds=_float_env("REQUEST_DELAY_SECONDS", 0.2, minimum=0.0),
        )

    @classmethod
    def from_env_with_max_age(cls, max_age_days: int) -> "CollectorConfig":
        """Load normal collector settings while overriding the requested date window."""
        config = cls.from_env()
        config.max_age_days = max(1, int(max_age_days))
        return config


@dataclass
class CollectionResult:
    jobs: list[dict[str, Any]]
    searches: int
    duplicate_count: int
    rejected_missing_date: int
    rejected_invalid_date: int
    rejected_out_of_window: int
    rejected_invalid_url: int
    errors: list[dict[str, str]]
    warnings: list[dict[str, str]]

    def as_dict(self) -> dict[str, Any]:
        return {
            "jobs": self.jobs,
            "counts": {
                "collected": len(self.jobs),
                "searches": self.searches,
                "duplicates": self.duplicate_count,
                "missingDate": self.rejected_missing_date,
                "invalidDate": self.rejected_invalid_date,
                "outsideDateWindow": self.rejected_out_of_window,
                "invalidUrl": self.rejected_invalid_url,
                "errors": len(self.errors),
            },
            "errors": self.errors,
            "warnings": self.warnings,
        }


def _csv_env(name: str, default: list[str]) -> list[str]:
    value = os.getenv(name, "").strip()
    if not value:
        return default.copy()

    # Recover from common .env mistakes such as:
    # SEARCH_LOCATIONS=SEARCH_LOCATIONS=United Kingdom,London,...
    assignment_prefix = re.compile(rf"^{re.escape(name)}\s*=\s*", re.IGNORECASE)
    while assignment_prefix.match(value):
        value = assignment_prefix.sub("", value, count=1).strip()

    parts = [part.strip() for part in value.split(",") if part.strip()]
    return parts if parts else default.copy()


def _int_env(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(str(os.getenv(name, default)).strip()))
    except ValueError:
        return default


def _float_env(name: str, default: float, minimum: float = 0.0) -> float:
    try:
        return max(minimum, float(str(os.getenv(name, default)).strip()))
    except ValueError:
        return default


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    text = str(value).strip()
    if text.lower() in {"none", "nan", "nat"}:
        return ""
    return text


def _posted_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, datetime_time.min)
    else:
        text = _text(value)
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            parsed = None
            for pattern in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y"):
                try:
                    parsed = datetime.strptime(text, pattern)
                    break
                except ValueError:
                    continue
            if parsed is None:
                return None

    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def canonical_url(value: Any) -> str:
    raw = _text(value)
    if not raw:
        return ""
    try:
        parts = urlsplit(raw)
    except ValueError:
        return ""
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"} or not parts.hostname:
        return ""
    host = parts.hostname.lower()
    if host.startswith("www.") and len(host) > 4:
        host = host[4:]
    try:
        port = parts.port
    except ValueError:
        return ""
    netloc = (
        host
        if (port is None or (scheme, port) in {("http", 80), ("https", 443)})
        else f"{host}:{port}"
    )
    query = urlencode(
        sorted(
            (key, val)
            for key, val in parse_qsl(parts.query, keep_blank_values=True)
            if not key.lower().startswith("utm_")
            and key.lower() not in TRACKING_QUERY_KEYS
        )
    )
    path = parts.path.rstrip("/") or "/"
    return urlunsplit((scheme, netloc, path, query, ""))


def _sponsorship_fields(description: str) -> tuple[str, str]:
    """Classify explicit sponsorship offers; vague mentions remain unconfirmed."""
    text = re.sub(r"\s+", " ", _text(description)).strip()
    if not text:
        return ("No explicit sponsorship offer found in the collected advert.", "Sponsorship not stated")

    negative = re.search(
        r"(?:\bno\s+(?:visa\s+)?sponsorship\b|"
        r"\b(?:visa\s+)?sponsorship\s+(?:is\s+)?(?:not\s+available|unavailable|not\s+offered|not\s+provided|not\s+supported)\b|"
        r"\b(?:we\s+)?(?:do\s+not|don't|cannot|can't|are\s+unable\s+to|unable\s+to|not\s+able\s+to|will\s+not|won't|does\s+not|doesn't)"
        r"\s+(?:currently\s+)?(?:offer|provide|support|give|sponsor)\s+(?:any\s+)?(?:a\s+)?(?:visa\s+)?sponsorship\b|"
        r"\b(?:we|the\s+employer)\s+(?:do\s+not|don't|cannot|can't|are\s+unable\s+to|will\s+not|won't|does\s+not|doesn't)\s+sponsor\b|"
        r"\b(?:we\s+)?(?:are\s+)?not\s+(?:currently\s+)?(?:offering|providing|supporting)\s+(?:any\s+)?(?:a\s+)?(?:visa\s+)?sponsorship\b|"
        r"\bmust\s+already\s+have\s+(?:the\s+)?right\s+to\s+work\s+(?:in\s+the\s+UK\s+)?without\s+(?:visa\s+)?sponsorship\b)",
        text,
        re.IGNORECASE,
    )
    if negative:
        excerpt = text[max(0, negative.start() - 65):min(len(text), negative.end() + 90)].strip()
        return (f"Advert states sponsorship is unavailable: {excerpt}", "Sponsorship unavailable")

    positive = re.search(
        r"(?:\b(?:visa\s+)?sponsorship\s+(?:is\s+)?(?:available|offered|provided)\b|"
        r"\b(?:visa\s+)?sponsorship\s+(?:can|will)\s+be\s+(?:provided|offered)\b|"
        r"\b(?:visa\s+)?sponsorship\s+will\s+be\s+(?:provided|offered)\b|"
        r"\b(?:we|the\s+company|the\s+employer)\s+(?:offer|offers|provide|provides)\s+(?:a\s+)?(?:visa\s+)?sponsorship\b|"
        r"\b(?:we|the\s+employer)\s+(?:can|will)\s+(?:provide|offer)\s+(?:a\s+)?(?:visa\s+)?sponsorship\b|"
        r"\b(?:we|the\s+employer)\s+(?:can|will)\s+sponsor\b|"
        r"\b(?:we|the\s+company|the\s+employer)\s+sponsor(?:s)?\s+(?:skilled\s+worker\s+visas?|work\s+visas?|eligible\s+candidates?|successful\s+candidates?)\b|"
        r"\b(?:we|the\s+company|the\s+employer)\s+(?:offer|offers|provide|provides)\s+skilled\s+worker\s+(?:visa\s+)?sponsorship\b|"
        r"\bskilled\s+worker\s+(?:visa\s+)?sponsorship\s+(?:is\s+)?(?:available|offered|provided)\b|"
        r"\bcertificate\s+of\s+sponsorship\s+(?:will\s+be|can\s+be)\s+(?:provided|issued)\b|"
        r"\bcos\s+(?:will\s+be|can\s+be)\s+(?:provided|issued)\b|"
        r"\b(?:this\s+)?(?:role|position|vacancy)\s+(?:offers|is\s+eligible\s+for)\s+(?:a\s+)?(?:visa\s+)?sponsorship\b|"
        r"\beligible\s+for\s+(?:a\s+)?(?:visa\s+)?sponsorship\b)",
        text,
        re.IGNORECASE,
    )
    if positive:
        excerpt = text[max(0, positive.start() - 65):min(len(text), positive.end() + 90)].strip()
        return (f"Explicit sponsorship offer found in advert: {excerpt}", "Sponsorship confirmed")

    return ("No explicit sponsorship offer found in the collected advert.", "Sponsorship not stated")


def _workplace_type(row: dict[str, Any]) -> str:
    value = _text(row.get("work_from_home_type")).title()
    if value:
        return value
    remote = row.get("is_remote")
    if remote is True or _text(remote).lower() in {"1", "yes", "true"}:
        return "Remote"
    return "Not specified"


def normalize_job(
    row: dict[str, Any], now: datetime, max_age_days: int
) -> tuple[dict[str, Any] | None, str]:
    raw_date = row.get("date_posted")
    if raw_date is None or _text(raw_date) == "":
        return (None, "missing_date")
    posted = _posted_datetime(raw_date)
    if posted is None:
        return (None, "invalid_date")
    age = now - posted
    if age < timedelta(0) and abs(age) > timedelta(days=1):
        return (None, "invalid_date")
    if age > timedelta(days=max_age_days):
        return (None, "outside_date_window")

    source_url = canonical_url(row.get("job_url"))
    application_url = canonical_url(row.get("job_url_direct")) or source_url
    if not source_url and not application_url:
        return (None, "invalid_url")
    source_url = source_url or application_url

    site = _text(row.get("site")) or "Other"
    if "totaljobs.com" in source_url.lower() or "totaljobs.com" in application_url.lower():
        site = "totaljobs"

    raw_id = _text(row.get("id"))
    stable_id = (
        f"{site.lower()}:{raw_id}"
        if raw_id
        else hashlib.sha256(source_url.encode("utf-8")).hexdigest()[:20]
    )
    description = _text(row.get("description"))
    evidence, sponsorship_status = _sponsorship_fields(description)
    location = _text(row.get("location")) or "UK location not supplied"
    postcode_match = UK_POSTCODE.search(f"{location} {description}")
    timestamp = now.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    return (
        {
            "id": stable_id,
            "employer": _text(row.get("employer") or row.get("company")) or "Employer not supplied",
            "title": _text(row.get("title")) or "Title not supplied",
            "location": location,
            "date": posted.date().isoformat(),
            "dateType": "Job board posting date",
            "description": description,
            "sponsorshipEvidence": evidence,
            "sponsorshipStatus": sponsorship_status,
            "sponsorRegisterMatch": "Not checked",
            "applicationUrl": application_url,
            "sourceUrl": source_url,
            "url": application_url,
            "source": site.replace("_", " ").title(),
            "workplaceType": _workplace_type(row),
            "postcode": postcode_match.group(0).upper() if postcode_match else "",
            "lastChecked": timestamp,
            "firstDiscovered": timestamp,
        },
        "",
    )


def _row_dicts(result: Any) -> list[dict[str, Any]]:
    if hasattr(result, "to_dict"):
        return [dict(row) for row in result.to_dict(orient="records")]
    if isinstance(result, list):
        return [dict(row) for row in result if isinstance(row, dict)]
    return []


def _simplify_query_for_google(term: str) -> str:
    """Google Jobs and LinkedIn work best with concise keywords rather than long OR chains."""
    cleaned = re.sub(r"[()\"]", "", term)
    if " AND " in cleaned:
        parts = [p.split(" OR ")[0].strip() for p in cleaned.split(" AND ") if p.strip()]
        return " ".join(parts) or "visa sponsorship"
    first_part = cleaned.split(" OR ")[0].strip()
    return first_part or "visa sponsorship"


def _scrape_single_pair_site(
    scrape_jobs_fn: Any,
    site: str,
    term: str,
    location: str,
    result_limit: int,
    hours_old: int,
    fetch_description: bool,
    request_delay_seconds: float = 0.0,
) -> tuple[str, str, str, Any, str | None]:
    site_clean = site.strip().lower()
    try:
        pacing_key = "google" if site_clean == "totaljobs" else site_clean
        if not _pace_job_board(pacing_key, request_delay_seconds):
            return (location, term, site_clean, None, "Source temporarily paused after a rate-limit response")

        if site_clean == "totaljobs":
            short_term = _simplify_query_for_google(term)
            totaljobs_kwargs: dict[str, Any] = {
                "site_name": ["google"],
                "search_term": short_term,
                "google_search_term": f"{short_term} jobs in {location} UK Totaljobs",
                "location": location,
                "results_wanted": min(result_limit, 50),
                "hours_old": hours_old,
                "country_indeed": "UK",
                "fetch_description": fetch_description,
                "linkedin_fetch_description": fetch_description,
                "verbose": 0,
            }
            frame = _call_jobspy_with_retry(scrape_jobs_fn, site_clean, totaljobs_kwargs)
            if hasattr(frame, "__setitem__") and len(frame) > 0:
                frame["site"] = "totaljobs"
            return (location, term, "totaljobs", frame, None)

        if site_clean not in NATIVE_JOBSPY_SITES:
            return (location, term, site_clean, [], None)

        clean_term = (
            _simplify_query_for_google(term)
            if site_clean in {"google", "linkedin"}
            else term
        )
        kwargs: dict[str, Any] = {
            "site_name": [site_clean],
            "search_term": clean_term,
            "location": location,
            "results_wanted": min(result_limit, 50)
            if site_clean == "linkedin"
            else result_limit,
            "hours_old": hours_old,
            "country_indeed": "UK",
            "fetch_description": fetch_description,
            "linkedin_fetch_description": fetch_description,
            "verbose": 0,
        }
        if site_clean == "google":
            kwargs["google_search_term"] = f"{clean_term} jobs in {location}, UK"
        frame = _call_jobspy_with_retry(scrape_jobs_fn, site_clean, kwargs)
        return (location, term, site_clean, frame, None)
    except Exception as exc:
        _record_job_board_error(site_clean, exc)
        return (location, term, site_clean, None, f"{type(exc).__name__}: {exc}"[:180])


def collect_jobs(
    config: CollectorConfig | None = None,
    smoke: bool = False,
    fetch_description: bool = False,
    max_jobs: int | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> CollectionResult:
    try:
        from jobspy import scrape_jobs
    except ImportError as exc:
        raise RuntimeError(
            "JobSpy is not installed. Install dependencies from requirements.txt."
        ) from exc

    config = config or CollectorConfig.from_env()
    terms = config.search_terms[:1] if smoke else config.search_terms
    locations = config.locations[:1] if smoke else config.locations
    result_limit = min(5, config.results_per_search) if smoke else config.results_per_search
    target_max = min(max(1, int(max_jobs)), 2000) if max_jobs is not None else 2000

    pairs = [
        (location, term)
        for location in locations
        for term in terms
    ][: 1 if smoke else config.max_searches_per_run]

    allowed_sites = NATIVE_JOBSPY_SITES | {"totaljobs"}
    sites = list(dict.fromkeys(
        s.strip().lower() for s in config.sites
        if s.strip() and s.strip().lower() in allowed_sites
    ))
    if not sites:
        sites = ["indeed", "glassdoor", "linkedin", "google", "totaljobs"]
    if smoke:
        sites = [s for s in sites if s in NATIVE_JOBSPY_SITES][:2] or ["indeed"]

    now = datetime.now(timezone.utc)
    start_monotonic = time.monotonic()
    jobs_by_url: dict[str, dict[str, Any]] = {}
    jobs_by_id: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    warnings: list[dict[str, str]] = []
    rejected = {
        "missing_date": 0,
        "invalid_date": 0,
        "outside_date_window": 0,
        "invalid_url": 0,
    }
    duplicate_count = 0
    hours_old = max(24, config.max_age_days * 24)

    tasks = [
        (site, term, location)
        for location, term in pairs
        for site in sites
        if not (site == "glassdoor" and location.strip().lower() in {"united kingdom", "uk", "great britain"})
    ]
    total_tasks = max(1, len(tasks))
    completed_tasks = 0
    max_workers = 2 if smoke else 4

    if callable(progress_callback):
        progress_callback(
            {
                "phase": "collecting",
                "completedSearches": 0,
                "totalSearches": total_tasks,
                "collectedJobs": 0,
                "targetMaxJobs": target_max,
                "currentSource": ", ".join(s.title() for s in sites),
                "elapsedSeconds": 0.0,
            }
        )

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        future_map = {
            pool.submit(
                _scrape_single_pair_site,
                scrape_jobs,
                site,
                term,
                location,
                result_limit,
                hours_old,
                fetch_description,
                config.request_delay_seconds,
            ): (site, term, location)
            for site, term, location in tasks
        }

        for future in as_completed(future_map):
            completed_tasks += 1
            location, term, site_name, frame, err_msg = future.result()

            if err_msg:
                errors.append(
                    {
                        "location": location,
                        "searchTerm": term,
                        "source": site_name,
                        "error": err_msg,
                    }
                )
            elif frame is not None:
                for row in _row_dicts(frame):
                    if not row.get("site"):
                        row["site"] = site_name
                    normalized, reason = normalize_job(row, now, config.max_age_days)
                    if normalized is None:
                        if reason in rejected:
                            rejected[reason] += 1
                        continue

                    key_url = canonical_url(normalized.get("sourceUrl"))
                    key_id = normalized["id"]
                    existing = jobs_by_url.get(key_url) or jobs_by_id.get(key_id)
                    if existing is not None:
                        duplicate_count += 1
                        if len(normalized.get("description", "")) > len(
                            existing.get("description", "")
                        ):
                            existing["description"] = normalized["description"]
                            evidence, status = _sponsorship_fields(existing["description"])
                            existing["sponsorshipEvidence"] = evidence
                            existing["sponsorshipStatus"] = status
                        continue

                    jobs_by_url[key_url] = normalized
                    jobs_by_id[key_id] = normalized

                attrs = getattr(frame, "attrs", {}) or {}
                for site, message in (attrs.get("errors") or {}).items():
                    errors.append(
                        {
                            "location": location,
                            "searchTerm": term,
                            "source": str(site),
                            "error": str(message)[:180],
                        }
                    )
                for site, messages in (attrs.get("warnings") or {}).items():
                    for message in messages if isinstance(messages, list) else [messages]:
                        warnings.append(
                            {
                                "location": location,
                                "source": str(site),
                                "warning": str(message)[:180],
                            }
                        )

            if callable(progress_callback):
                progress_callback(
                    {
                        "phase": "collecting",
                        "completedSearches": completed_tasks,
                        "totalSearches": total_tasks,
                        "collectedJobs": min(len(jobs_by_url), target_max),
                        "targetMaxJobs": target_max,
                        "currentSource": site_name.title(),
                        "elapsedSeconds": round(time.monotonic() - start_monotonic, 1),
                    }
                )

            if len(jobs_by_url) >= target_max:
                for pending in future_map:
                    if not pending.done():
                        pending.cancel()
                break

    collected_list = list(jobs_by_url.values())[:target_max]

    return CollectionResult(
        jobs=collected_list,
        searches=completed_tasks,
        duplicate_count=duplicate_count,
        rejected_missing_date=rejected["missing_date"],
        rejected_invalid_date=rejected["invalid_date"],
        rejected_out_of_window=rejected["outside_date_window"],
        rejected_invalid_url=rejected["invalid_url"],
        errors=errors,
        warnings=warnings,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Collect real, recent UK job listings with JobSpy."
    )
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="Run one small real-data search for validation.",
    )
    parser.add_argument(
        "--summary-only",
        action="store_true",
        help="Do not print listing titles after the summary.",
    )
    args = parser.parse_args()
    try:
        result = collect_jobs(smoke=args.smoke)
    except RuntimeError as exc:
        parser.error(str(exc))
        return 1

    print(json.dumps(result.as_dict()["counts"], indent=2))
    if result.errors:
        print("Search errors:", json.dumps(result.errors[:5], indent=2))
    if not args.summary_only:
        for job in result.jobs[:10]:
            print(
                f"{job['source']} | {job['date']} | {job['title']} | {job['employer']}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
