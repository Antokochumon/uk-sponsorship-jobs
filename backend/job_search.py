"""Interactive UK job search adapters and official sponsor-register matching."""
from __future__ import annotations

import difflib
import os
import re
import threading
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

from collect_jobs import (
    _call_jobspy_with_retry,
    _csv_env,
    _pace_job_board,
    canonical_url,
    normalize_job,
)

JOBS_SEARCH_URL = "https://www.jobs.service.gov.uk/jobs/search"
JOBS_BASE_URL = "https://www.jobs.service.gov.uk"
REQUEST_HEADERS = {
    "User-Agent": "UKJobFinder/1.0",
    "Accept": "text/html,application/xhtml+xml,application/json",
}
RESULT_LIMIT = 2000

SEARCH_TERMS = (
    "care assistant",
    "care worker",
    "support worker",
    "healthcare assistant",
    "nurse",
    "warehouse operative",
    "cleaner",
    "customer service",
    "kitchen assistant",
    "software developer",
    "data analyst",
    "administrator",
    "engineer",
    "accountant",
    "teacher",
    "teaching assistant",
)

ROLE_EXPANSIONS = {
    "care": ("care assistant", "care worker", "support worker"),
    "carer": ("care assistant", "care worker", "support worker"),
    "nurse": ("registered nurse", "staff nurse", "nursing assistant"),
    "warehouse": ("warehouse operative", "warehouse assistant", "picker packer"),
    "cleaner": ("cleaning operative", "domestic assistant"),
    "developer": ("software developer", "software engineer"),
    "teacher": ("teacher", "teaching assistant"),
}

SPONSOR_CACHE_SECONDS = 86400
_sponsor_cache: tuple[float, set[str], str, int] | None = None
_sponsor_lock = threading.Lock()
_sponsor_refreshing = False


def correct_query(query: str) -> str:
    words = query.split()
    vocabulary = { word.lower() for phrase in SEARCH_TERMS for word in phrase.split() }
    corrected = []
    for word in words:
        clean = re.sub(r"[^a-zA-Z'-]", "", word)
        if len(clean) >= 4 and clean.lower() not in vocabulary:
            match = difflib.get_close_matches(clean.lower(), vocabulary, n=1, cutoff=0.82)
            if match:
                word = re.sub(re.escape(clean), match[0], word, count=1, flags=re.IGNORECASE)
        corrected.append(word)
    return " ".join(corrected)


def search_terms(query: str) -> list[str]:
    corrected = correct_query(query).strip()
    terms = [corrected] if corrected else []
    if query.strip() and query.strip().lower() != corrected.lower():
        terms.insert(0, query.strip())
    for token in re.findall(r"[a-z]+", corrected.lower()):
        terms.extend(ROLE_EXPANSIONS.get(token, ()))
    return list(dict.fromkeys(term for term in terms if term))[:4]


def relevance_score(job: dict[str, Any], query: str) -> int:
    if not query.strip():
        return 0
    title = str(job.get("title", "")).lower()
    description = str(job.get("description", "")).lower()
    requested = query.strip().lower()
    corrected = correct_query(query).strip().lower()
    if requested and requested in title:
        return 120
    if corrected and corrected in title:
        return 105
    expansions = search_terms(query)
    if any(term.lower() in title for term in expansions):
        return 100
    if any(
        token in title
        for token in re.findall(r"[a-z]+", corrected)
        if len(token) >= 3
    ):
        return 70
    if corrected and corrected in description:
        return 45
    return 10


def _safe_url(value: str, base: str = "") -> str:
    candidate = urljoin(base, value.strip()) if base else value.strip()
    try:
        parsed = urlsplit(candidate)
    except ValueError:
        return ""
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        return ""
    if parsed.username or parsed.password or "." not in parsed.hostname:
        return ""
    return candidate


def _parse_posted_date(value: str, now: datetime) -> str:
    text = re.sub(r"^Added on\s+", "", value.strip(), flags=re.IGNORECASE)
    for pattern in ("%d %b %Y", "%d %B %Y", "%d/%m/%Y", "%Y-%m-%d"):
        try:
            parsed = datetime.strptime(text, pattern).replace(tzinfo=timezone.utc)
            if now - parsed <= timedelta(days=28) and parsed - now <= timedelta(days=1):
                return parsed.isoformat(timespec="seconds").replace("+00:00", "Z")
            return ""
        except ValueError:
            continue
    return ""


def parse_gov_jobs(html: str, now: datetime | None = None) -> list[dict[str, Any]]:
    now = now or datetime.now(timezone.utc)
    soup = BeautifulSoup(html, "html.parser")
    results: list[dict[str, Any]] = []
    seen: set[str] = set()

    for link in soup.select('a[href*="/jobs/"]'):
        href = link.get("href", "")
        source_url = _safe_url(href, JOBS_BASE_URL)
        if not source_url:
            continue
        try:
            source_parts = urlsplit(source_url)
        except ValueError:
            continue
        if source_parts.hostname not in {"www.jobs.service.gov.uk", "jobs.service.gov.uk"}:
            continue
        if not re.fullmatch(r"/jobs/[a-fA-F0-9]{20,40}", source_parts.path):
            continue

        title = link.get_text(" ", strip=True)
        if not title or title.lower() in {"read more", "apply"} or source_url in seen:
            continue

        card = link.find_parent("li") or link.parent
        for _ in range(3):
            if card and len(card.get_text("\n", strip=True).splitlines()) < 3 and card.parent:
                card = card.parent
        lines = [
            re.sub(r"\s+", " ", line).strip()
            for line in (card.get_text("\n", strip=True).splitlines() if card else [title])
            if line.strip()
        ]
        if len(lines) > 20:
            continue

        title_index = next(
            (index for index, line in enumerate(lines) if title in line),
            0,
        )
        employer_location = lines[title_index + 1] if len(lines) > title_index + 1 else ""
        if " - " in employer_location:
            employer, location = employer_location.rsplit(" - ", 1)
        else:
            employer, location = employer_location or "Employer not supplied", "UK"

        added = next(
            (line for line in lines if re.match(r"Added on\s+", line, re.IGNORECASE)),
            "",
        )
        posted = _parse_posted_date(added, now)
        if not posted:
            continue

        type_text = " ".join(lines[title_index + 2 : title_index + 6])
        type_match = re.search(
            r"full[ -]?time|part[ -]?time|contract|temporary|internship",
            type_text,
            re.IGNORECASE,
        )
        job_type = type_match.group(0).lower().replace("-", " ") if type_match else ""
        if job_type == "fulltime":
            job_type = "full time"
        elif job_type == "parttime":
            job_type = "part time"

        salary = next((line for line in lines if "£" in line), "")
        seen.add(source_url)
        results.append(
            {
                "id": source_url.rsplit("/", 1)[-1],
                "title": title,
                "employer": employer.strip() or "Employer not supplied",
                "location": location.strip() or "UK",
                "date": posted,
                "salary": salary,
                "jobType": job_type.title(),
                "description": " ".join(lines)[:1200],
                "source": "UK Government Jobs",
                "sourceUrl": source_url,
                "applicationUrl": source_url,
                "url": source_url,
            }
        )
    return results


def sponsorship_evidence(description: str) -> tuple[str, str]:
    """Return positive evidence only when the advert clearly offers sponsorship.

    A bare mention of a Certificate of Sponsorship, possible sponsorship, or
    sponsorship being considered is not enough to call a vacancy verified.
    Explicit refusal wording always takes precedence over positive wording.
    """
    text = re.sub(r"\s+", " ", description or "").strip()
    if not text:
        return (
            "No explicit sponsorship offer found in the complete advert text.",
            "Sponsorship not stated",
        )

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

    return (
        "No explicit sponsorship offer found in the complete advert text.",
        "Sponsorship not stated",
    )


def _employer_key(value: str) -> str:
    """Normalise employer names the same way as the Apps Script register matcher."""
    normalized = unicodedata.normalize("NFKD", value or "").encode("ascii", "ignore").decode("ascii")
    normalized = normalized.lower().replace("&", " and ")
    normalized = re.sub(
        r"\b(limited|ltd|plc|llp|incorporated|inc|corporation|corp|the)\b",
        " ",
        normalized,
    )
    return re.sub(r"[^a-z0-9]+", " ", normalized).strip()


def _sponsor_feed_url() -> str:
    return (os.getenv("APPS_SCRIPT_URL", "") or os.getenv("APPS_SCRIPT_READ_URL", "")).strip()


def _refresh_sponsor_register() -> None:
    """Refresh the sponsor cache without blocking a live job search."""
    global _sponsor_cache, _sponsor_refreshing
    feed_url = _sponsor_feed_url()
    if not feed_url:
        with _sponsor_lock:
            _sponsor_refreshing = False
        return
    try:
        response = requests.get(
            feed_url,
            params={"action": "sponsors", "_": int(time.time() * 1000)},
            headers={"Accept": "application/json"},
            timeout=(5, 30),
        )
        response.raise_for_status()
        payload = response.json()
        companies = payload.get("companies") if isinstance(payload, dict) else None
        if not isinstance(companies, list):
            raise ValueError("Google Sheets sponsor feed did not contain a companies array")
        names = {
            _employer_key(str(row.get("employerName", "")))
            for row in companies
            if isinstance(row, dict)
        }
        names.discard("")
        with _sponsor_lock:
            _sponsor_cache = (
                time.monotonic(),
                names,
                "Google Sheets Sponsors tab",
                len(names),
            )
    except (requests.RequestException, ValueError):
        pass
    finally:
        with _sponsor_lock:
            _sponsor_refreshing = False


def _load_sponsor_register() -> tuple[set[str], str, int, str]:
    """Return cached sponsor data and schedule refreshes without network I/O."""
    global _sponsor_refreshing
    now = time.monotonic()
    with _sponsor_lock:
        cached = _sponsor_cache
        cache_fresh = bool(cached and now - cached[0] < SPONSOR_CACHE_SECONDS)
        if not cache_fresh and not _sponsor_refreshing and _sponsor_feed_url():
            _sponsor_refreshing = True
            threading.Thread(
                target=_refresh_sponsor_register,
                name="sponsor-refresh",
                daemon=True,
            ).start()
    if cached:
        return (cached[1], cached[2], cached[3], "")
    if not _sponsor_feed_url():
        return (set(), "", 0, "Google Sheets sponsor feed is not configured")
    return (set(), "", 0, "Google Sheets sponsor feed temporarily unavailable")


def annotate_sponsorship(job: dict[str, Any], sponsor_names: set[str]) -> dict[str, Any]:
    evidence, status = sponsorship_evidence(str(job.get("description", "")))
    employer = _employer_key(str(job.get("employer", "")))
    matched = bool(employer and employer in sponsor_names)
    if status == "Sponsorship unavailable":
        pass
    elif status == "Sponsorship confirmed" and matched:
        status = "Sponsorship confirmed"
    elif status == "Sponsorship confirmed" and sponsor_names:
        status = "Unverified licence"
    elif matched:
        status = "Sponsorship not stated"

    job["sponsorshipEvidence"] = evidence
    job["sponsorshipStatus"] = status
    if sponsor_names:
        sponsor_status = f"Matched: {job.get('employer', '')}" if matched else "No exact employer match"
    else:
        sponsor_status = "Not checked; register unavailable"
    job["sponsorRegisterMatch"] = sponsor_status
    return job


def _salary_value(raw: dict[str, Any]) -> tuple[float | None, float | None, str]:
    minimum = raw.get("min_amount") or raw.get("salary_min")
    maximum = raw.get("max_amount") or raw.get("salary_max")
    interval = str(raw.get("interval") or raw.get("salary_interval") or "yearly").lower()
    factor = {
        "hourly": 1950,
        "weekly": 52,
        "monthly": 12,
        "daily": 260,
    }.get(interval, 1)
    try:
        low = float(minimum) * factor if minimum not in (None, "") else None
        high = float(maximum) * factor if maximum not in (None, "") else None
    except (TypeError, ValueError):
        return (None, None, "")
    if low and high:
        salary = f"£{low:,.0f}-£{high:,.0f} per year"
    elif low or high:
        salary = f"£{format(low or high, ',.0f')} per year"
    else:
        salary = ""
    return (low, high, salary)


def _gov_salary_amounts(salary: str) -> list[float]:
    values = [
        float(value.replace(",", ""))
        for value in re.findall(r"£\s*([\d,]+(?:\.\d+)?)", salary or "")
    ]
    interval = (salary or "").lower()
    if re.search(r"per hour|an hour|hourly", interval):
        factor = 1950
    elif re.search(r"per week|a week|weekly", interval):
        factor = 52
    elif re.search(r"per month|a month|monthly", interval):
        factor = 12
    elif re.search(r"per day|a day|daily", interval):
        factor = 260
    else:
        factor = 1
    return [value * factor for value in values]


def _get_job_details(job: dict[str, Any]) -> dict[str, Any]:
    try:
        response = requests.get(
            job["sourceUrl"],
            headers=REQUEST_HEADERS,
            timeout=(5, 12),
        )
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")
        main = soup.select_one("main") or soup
        description = main.get_text(" ", strip=True)
        if description:
            job["description"] = description[:12000]
        for anchor in main.select("a[href]"):
            href = _safe_url(anchor.get("href", ""), job["sourceUrl"])
            if (
                href
                and "apply" in anchor.get_text(" ", strip=True).lower()
                and not href.startswith(f"{JOBS_BASE_URL}/jobs/")
            ):
                job["applicationUrl"] = href
                job["url"] = href
                break
        close_date = re.search(
            r"(?:advert|application|job)\s+(?:closes?|closing date)\s+(?:on\s+)?(?:\w+\s+)?(\d{1,2}\s+[A-Za-z]+\s+\d{4})",
            job.get("description", ""),
            re.IGNORECASE,
        )
        if close_date:
            for pattern in ("%d %b %Y", "%d %B %Y"):
                try:
                    closing = datetime.strptime(close_date.group(1), pattern).replace(
                        tzinfo=timezone.utc
                    )
                    if closing.date() < datetime.now(timezone.utc).date():
                        job["closed"] = True
                    break
                except ValueError:
                    continue
    except requests.RequestException:
        pass
    return job


def fetch_gov_jobs(
    query: str, location: str, radius: int, days: int, limit: int
) -> tuple[list[dict[str, Any]], str]:
    params: dict[str, Any] = {"pageNumber": 1, "distance": radius}
    if query.strip():
        params["keywords"] = correct_query(query)
    if location.strip():
        params["location"] = location.strip()
    try:
        response = requests.get(
            JOBS_SEARCH_URL,
            params=params,
            headers={
                **REQUEST_HEADERS,
                "Accept": "text/html,application/xhtml+xml,application/json",
            },
            timeout=(5, 15),
        )
        response.raise_for_status()
        jobs = parse_gov_jobs(response.text)[:limit]
    except requests.HTTPError as exc:
        code = exc.response.status_code if exc.response is not None else "unknown"
        return ([], f"Government Jobs returned HTTP {code}")
    except requests.RequestException as exc:
        return ([], f"Government Jobs request failed ({type(exc).__name__})")

    with ThreadPoolExecutor(max_workers=10) as pool:
        detailed = list(pool.map(_get_job_details, jobs))

    now = datetime.now(timezone.utc)
    current = []
    for detail in detailed:
        posted = datetime.fromisoformat(detail["date"].replace("Z", "+00:00"))
        if not detail.get("closed") and now - posted <= timedelta(days=days):
            current.append(detail)
    return (current, "")


def _scrape_site_jobspy(
    site: str,
    term: str,
    location: str,
    radius: int,
    days: int,
    job_type: str,
    results_wanted: int,
) -> tuple[str, list[dict[str, Any]], str | None]:
    """Scrape a single site with error isolation so one failing site never blocks others."""
    try:
        from jobspy import scrape_jobs

        site_lower = site.strip().lower()
        try:
            configured_delay = max(0.0, float(os.getenv("REQUEST_DELAY_SECONDS", "0.2")))
        except ValueError:
            configured_delay = 0.2
        pacing_key = "google" if site_lower == "totaljobs" else site_lower
        if not _pace_job_board(pacing_key, configured_delay):
            return (site_lower, [], f"{site_lower}: temporarily paused after a rate-limit response")

        if site_lower == "totaljobs":
            loc_str = location.strip() or "United Kingdom"
            kwargs: dict[str, Any] = {
                "site_name": ["google"],
                "search_term": term,
                "google_search_term": f"{term} totaljobs jobs in {loc_str}, UK",
                "location": loc_str,
                "results_wanted": results_wanted,
                "hours_old": max(24, days * 24),
                "country_indeed": "UK",
                "distance": radius,
                "fetch_description": False,
                "verbose": 0,
            }
            if job_type:
                kwargs["job_type"] = job_type
            frame = _call_jobspy_with_retry(scrape_jobs, site_lower, kwargs)
            rows = (
                [dict(row, site="totaljobs") for row in frame.to_dict(orient="records")]
                if hasattr(frame, "to_dict")
                else []
            )
            return ("totaljobs", rows, None)

        kwargs = {
            "site_name": [site_lower],
            "search_term": term,
            "results_wanted": results_wanted,
            "hours_old": max(24, days * 24),
            "country_indeed": "UK",
            "distance": radius,
            "fetch_description": site_lower == "linkedin",
            "verbose": 0,
        }
        if location.strip():
            kwargs["location"] = location.strip()
        if job_type:
            kwargs["job_type"] = job_type
        if site_lower == "google":
            loc_str = location.strip() or "United Kingdom"
            kwargs["google_search_term"] = f"{term} jobs in {loc_str}, UK"

        frame = _call_jobspy_with_retry(scrape_jobs, site_lower, kwargs)
        rows = (
            [dict(row) for row in frame.to_dict(orient="records")]
            if hasattr(frame, "to_dict")
            else []
        )
        return (site_lower, rows, None)
    except Exception as exc:
        return (site, [], f"{site}: {type(exc).__name__}")


def search_jobspy(
    query: str,
    location: str,
    radius: int,
    days: int,
    salary_min: int | None,
    salary_max: int | None,
    job_type: str,
    limit: int,
) -> tuple[list[dict[str, Any]], list[str]]:
    sites = [
        site.strip().lower()
        for site in _csv_env(
            "JOBSPY_SEARCH_SITES",
            ["indeed", "glassdoor", "linkedin", "google", "totaljobs"],
        )
        if site.strip()
    ]
    allowed_sites = {"indeed", "glassdoor", "linkedin", "google", "totaljobs"}
    sites = list(dict.fromkeys(site for site in sites if site in allowed_sites))
    if not sites:
        sites = ["indeed", "glassdoor", "linkedin", "google", "totaljobs"]

    terms = (search_terms(query) or [location.strip() or "jobs"])[:2]
    per_site_limit = max(20, min(150, limit // max(1, len(sites))))
    jobs: list[dict[str, Any]] = []
    errors: list[str] = []
    seen_ids: set[str] = set()
    futures = []

    with ThreadPoolExecutor(max_workers=min(12, max(1, len(sites) * len(terms)))) as pool:
        for term in terms:
            for site in sites:
                futures.append(
                    pool.submit(
                        _scrape_site_jobspy,
                        site,
                        term,
                        location,
                        radius,
                        days,
                        job_type,
                        per_site_limit,
                    )
                )
        now = datetime.now(timezone.utc)
        for future in futures:
            try:
                site_name, rows, err = future.result(timeout=25)
                if err:
                    errors.append(err)
                for row in rows:
                    if not row.get("site"):
                        row["site"] = site_name
                    normalized, _ = normalize_job(row, now, max_age_days=days)
                    if not normalized:
                        continue
                    job_id = f"{site_name}:{normalized['id']}"
                    if job_id in seen_ids:
                        continue
                    low, high, salary = _salary_value(row)
                    if salary_min is not None and (high or low or 0) < salary_min:
                        continue
                    if salary_max is not None and (low or high or 0) > salary_max:
                        continue
                    if salary:
                        normalized["salary"] = salary
                    type_value = (
                        str(row.get("job_type") or "")
                        .lower()
                        .replace("_", " ")
                        .replace("-", " ")
                    )
                    if job_type and type_value and job_type.replace("time", " time") not in type_value:
                        continue
                    if type_value in {
                        "fulltime",
                        "full time",
                        "parttime",
                        "part time",
                        "contract",
                        "temporary",
                        "internship",
                    }:
                        normalized["jobType"] = (
                            "Full time"
                            if "full" in type_value
                            else "Part time"
                            if "part" in type_value
                            else type_value.title()
                        )
                    seen_ids.add(job_id)
                    jobs.append(normalized)
            except Exception as exc:
                errors.append(type(exc).__name__)
    return (jobs[:limit], errors)


def search_live_jobs(
    query: str,
    location: str,
    radius: int,
    days: int,
    salary_min: int | None,
    salary_max: int | None,
    job_type: str,
    limit: int = RESULT_LIMIT,
) -> dict[str, Any]:
    limit = max(1, min(limit, RESULT_LIMIT))
    with ThreadPoolExecutor(max_workers=2) as executor:
        gov_future = executor.submit(fetch_gov_jobs, query, location, radius, days, limit)
        jobspy_future = executor.submit(
            search_jobspy,
            query,
            location,
            radius,
            days,
            salary_min,
            salary_max,
            job_type,
            limit,
        )
        gov_jobs, gov_error = gov_future.result()
        jobspy_jobs, jobspy_errors = jobspy_future.result()

    combined: dict[str, dict[str, Any]] = {}
    for job in [*gov_jobs, *jobspy_jobs]:
        key = canonical_url(str(job.get("sourceUrl") or job.get("url") or ""))
        fingerprint = "|".join(
            re.sub(r"[^a-z0-9]+", "", str(job.get(field, "")).lower())
            for field in ("employer", "title", "location")
        )
        key = key or fingerprint
        if not key:
            continue
        job["date"] = str(job.get("date", ""))[:10]
        job["_fingerprint"] = fingerprint
        if key not in combined or len(str(job.get("description", ""))) > len(
            str(combined[key].get("description", ""))
        ):
            combined[key] = job

    register_names, register_url, register_count, register_error = _load_sponsor_register()
    results = []
    seen_fingerprints: set[str] = set()
    for item in combined.values():
        fingerprint = item.pop("_fingerprint", "")
        if fingerprint and fingerprint in seen_fingerprints:
            continue
        if fingerprint:
            seen_fingerprints.add(fingerprint)
        annotate_sponsorship(item, register_names)
        item["relevanceScore"] = relevance_score(item, query)
        if item.get("source") == "UK Government Jobs" and (
            salary_min is not None or salary_max is not None
        ):
            amounts = _gov_salary_amounts(str(item.get("salary", "")))
            if not amounts:
                item["_salaryRejected"] = True
            elif salary_min is not None and max(amounts) < salary_min:
                item["_salaryRejected"] = True
            elif salary_max is not None and min(amounts) > salary_max:
                item["_salaryRejected"] = True
        if not item.pop("_salaryRejected", False):
            results.append(item)

    results.sort(
        key=lambda job: (job.get("relevanceScore", 0), str(job.get("date", ""))),
        reverse=True,
    )
    errors = []
    if gov_error:
        errors.append({"source": "UK Government Jobs", "error": gov_error})
    if jobspy_errors and not jobspy_jobs:
        errors.append({"source": "JobSpy", "error": "All JobSpy searches failed"})

    return {
        "jobs": results[:limit],
        "sources": {
            "ukGovernmentJobs": len(gov_jobs),
            "jobSpy": len(jobspy_jobs),
        },
        "sponsorRegister": {
            "available": bool(register_names),
            "url": register_url,
            "rowCount": register_count,
            **({"error": register_error} if register_error else {}),
        },
        "errors": errors,
    }
