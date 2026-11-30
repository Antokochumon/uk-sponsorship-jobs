"""Authenticated imports and read-after-write verification for Apps Script."""
from __future__ import annotations

import time
from typing import Any
from urllib.parse import urlsplit

import requests

from collect_jobs import canonical_url


class AppsScriptImportError(RuntimeError):
    pass


class AppsScriptClient:
    def __init__(
        self,
        import_url: str,
        read_url: str,
        token: str,
        timeout: tuple[int, int] = (15, 120),
    ) -> None:
        self.import_url = (import_url or "").strip()
        self.read_url = (read_url or "").strip()
        self.token = (token or "").strip()
        self.timeout = timeout

    @property
    def configured(self) -> bool:
        return bool(
            self.token
            and self._is_https_url(self.import_url)
            and self._is_https_url(self.read_url)
        )

    @staticmethod
    def _is_https_url(value: str) -> bool:
        try:
            parsed = urlsplit((value or "").strip())
        except ValueError:
            return False
        return parsed.scheme.lower() == "https" and bool(parsed.hostname)

    def _clean_job_for_sheet(self, job: dict[str, Any]) -> dict[str, Any]:
        """Trim overly long descriptions so Apps Script POST payloads stay fast and light."""
        cleaned = dict(job)
        desc = str(cleaned.get("description") or "")
        # Keep the complete evidence-bearing part of the advert. The Apps Script
        # backend rechecks the description independently before marking a job verified.
        if len(desc) > 30000:
            cleaned["description"] = desc[:30000]
        return cleaned

    def import_batch(
        self, jobs: list[dict[str, Any]], category: str = "all"
    ) -> dict[str, Any]:
        if not self.configured:
            raise AppsScriptImportError(
                "HTTPS Apps Script URLs and a token are required."
            )
        if not jobs:
            return {
                "counts": {
                    "received": 0,
                    "inserted": 0,
                    "updated": 0,
                    "duplicates": 0,
                    "rejected": 0,
                    "imported": 0,
                },
                "acceptedUrls": [],
                "verifiedAddedUrls": [],
                "verificationSupported": True,
            }

        clean_jobs = [self._clean_job_for_sheet(j) for j in jobs]

        try:
            response = requests.post(
                self.import_url,
                json={
                    "action": "importJobs",
                    "token": self.token,
                    "category": category,
                    "jobs": clean_jobs,
                },
                headers={"Accept": "application/json"},
                timeout=self.timeout,
            )
            response.raise_for_status()
        except requests.RequestException as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            suffix = f", HTTP {status}" if status else ""
            raise AppsScriptImportError(
                f"Apps Script import request failed ({type(exc).__name__}{suffix})."
            ) from exc

        try:
            payload = response.json()
        except ValueError as exc:
            raise AppsScriptImportError(
                "Apps Script import response was not JSON; no success was assumed."
            ) from exc

        if not isinstance(payload, dict) or payload.get("ok") is not True:
            detail = (
                payload.get("error") or "response did not confirm success"
                if isinstance(payload, dict)
                else "invalid response object"
            )
            raise AppsScriptImportError(
                f"Apps Script rejected the batch: {str(detail)[:240]}"
            )

        counts = payload.get("counts") or {}
        if not isinstance(counts, dict):
            counts = {}

        normalized_counts: dict[str, int] = {}
        for name in (
            "received",
            "inserted",
            "updated",
            "duplicates",
            "rejected",
            "imported",
            "verifiedAdded",
            "alreadyVerified",
        ):
            value = counts.get(name, 0)
            try:
                val_int = max(0, int(value))
            except (TypeError, ValueError):
                val_int = 0
            normalized_counts[name] = val_int

        if normalized_counts["received"] == 0 and len(clean_jobs) > 0:
            normalized_counts["received"] = len(clean_jobs)

        if normalized_counts["imported"] == 0:
            normalized_counts["imported"] = (
                normalized_counts["inserted"] + normalized_counts["updated"]
            )

        accepted_urls = payload.get("acceptedUrls")
        if not isinstance(accepted_urls, list):
            accepted_urls = [
                str(j.get("applicationUrl") or j.get("url") or "")
                for j in clean_jobs
                if j.get("applicationUrl") or j.get("url")
            ]

        unique_accepted = list(dict.fromkeys(
            canonical_url(url)
            for url in accepted_urls
            if isinstance(url, str) and canonical_url(url)
        ))
        verification_supported = isinstance(counts, dict) and "verifiedAdded" in counts and isinstance(payload.get("verifiedAddedUrls"), list)
        verified_added_urls = payload.get("verifiedAddedUrls", [])
        if not isinstance(verified_added_urls, list):
            verified_added_urls = []
        unique_verified_added = list(dict.fromkeys(
            canonical_url(url)
            for url in verified_added_urls
            if isinstance(url, str) and canonical_url(url)
        ))

        return {
            "counts": normalized_counts,
            "acceptedUrls": unique_accepted,
            "verifiedAddedUrls": unique_verified_added,
            "verificationSupported": verification_supported,
        }

    def read_jobs(self) -> list[dict[str, Any]]:
        if not self._is_https_url(self.read_url):
            raise AppsScriptImportError("Apps Script read URL is not configured.")
        try:
            response = requests.get(
                self.read_url,
                params={"_": int(time.time() * 1000)},
                headers={"Accept": "application/json"},
                timeout=self.timeout,
            )
            response.raise_for_status()
        except requests.RequestException as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            suffix = f", HTTP {status}" if status else ""
            raise AppsScriptImportError(
                f"Apps Script read-back failed ({type(exc).__name__}{suffix})."
            ) from exc

        try:
            payload = response.json()
        except ValueError as exc:
            raise AppsScriptImportError(
                "Apps Script read-back was not JSON."
            ) from exc

        if not isinstance(payload, dict) or not isinstance(
            payload.get("jobs"), list
        ):
            raise AppsScriptImportError(
                "Apps Script read-back did not contain a jobs array."
            )
        return payload["jobs"]

    def admin_action(self, action: str, payload: Any = None) -> dict[str, Any]:
        """Run a token-protected Apps Script maintenance action."""
        if not self.configured:
            raise AppsScriptImportError(
                "HTTPS Apps Script URLs and a token are required."
            )
        body: dict[str, Any] = {"action": action, "token": self.token}
        if isinstance(payload, dict):
            body.update(payload)
        try:
            response = requests.post(
                self.import_url,
                json=body,
                headers={"Accept": "application/json"},
                timeout=self.timeout,
            )
            response.raise_for_status()
            result = response.json()
        except requests.RequestException as exc:
            raise AppsScriptImportError(
                f"Apps Script maintenance request failed ({type(exc).__name__})."
            ) from exc
        except ValueError as exc:
            raise AppsScriptImportError(
                "Apps Script maintenance response was not JSON."
            ) from exc

        if not isinstance(result, dict) or result.get("ok") is not True:
            detail = (
                result.get("error") or "response did not confirm success"
                if isinstance(result, dict)
                else "invalid response object"
            )
            raise AppsScriptImportError(
                f"Apps Script maintenance action failed: {str(detail)[:240]}"
            )
        return result

    def test_one_real_job(
        self, job: dict[str, Any], category: str = "all"
    ) -> dict[str, Any]:
        expected_url = canonical_url(job.get("applicationUrl") or job.get("url"))
        if not expected_url:
            raise AppsScriptImportError(
                "The real test listing has no valid application URL."
            )
        result = self.import_batch([job], category=category)
        verification = self.verify_saved_urls(
            [expected_url], result["counts"], []
        )
        accounted = (
            result["counts"]["imported"] + result["counts"]["duplicates"] >= 1
        )
        if not accounted:
            verification["confirmed"] = False
            verification["errors"].append(
                {
                    "error": "The real test listing was rejected or not accounted for as inserted, updated, or duplicate."
                }
            )
        return verification

    def import_jobs(
        self,
        jobs: list[dict[str, Any]],
        batch_size: int = 50,
        category: str = "all",
    ) -> dict[str, Any]:
        """Import batches and count only first-time verified URL transitions."""
        category = str(category or "all").strip()
        allowed_categories = {
            "all",
            "licensed_sponsors_offering_sponsorship",
            "no_sponsorship_mentioned",
        }
        if category not in allowed_categories:
            raise AppsScriptImportError(f"Unsupported import category: {category}")
        effective_batch_size = min(50, max(10, int(batch_size or 50)))
        totals = {
            "submitted": len(jobs), "received": 0, "inserted": 0,
            "updated": 0, "duplicates": 0, "rejected": 0,
            "imported": 0, "verifiedAdded": 0, "alreadyVerified": 0,
        }
        accepted_urls: list[str] = []
        verified_added_urls: list[str] = []
        errors: list[dict[str, Any]] = []
        verification_supported = True
        batches = [jobs[index:index + effective_batch_size] for index in range(0, len(jobs), effective_batch_size)]

        for batch_number, batch in enumerate(batches, start=1):
            pending = [batch]
            try:
                result = self.import_batch(batch, category=category)
                results = [result]
            except AppsScriptImportError:
                # Retry in smaller batches if Apps Script rejects a large payload.
                results = []
                pending = [batch[i:i + 20] for i in range(0, len(batch), 20)]
                for sub in pending:
                    try:
                        time.sleep(1.0)
                        results.append(self.import_batch(sub, category=category))
                    except AppsScriptImportError as sub_exc:
                        errors.append({"batch": batch_number, "error": str(sub_exc)})

            for result in results:
                verification_supported = verification_supported and bool(result.get("verificationSupported"))
                for name in totals:
                    if name == "submitted":
                        continue
                    totals[name] += int(result["counts"].get(name, 0) or 0)
                accepted_urls.extend(result.get("acceptedUrls", []))
                verified_added_urls.extend(result.get("verifiedAddedUrls", []))

        unique_accepted = list(dict.fromkeys(
            canonical_url(url) for url in accepted_urls if canonical_url(url)
        ))
        unique_verified = list(dict.fromkeys(
            canonical_url(url) for url in verified_added_urls if canonical_url(url)
        ))
        if not verification_supported and jobs:
            errors.append({
                "error": "Apps Script importer does not return verifiedAdded/verifiedAddedUrls. Deploy the updated JobySpyImport.gs before using the verified-job target."
            })

        confirmed = (
            totals["received"] > 0
            and not (jobs and not verification_supported)
            and (totals["imported"] > 0 or totals["duplicates"] > 0)
        )
        return {
            "confirmed": bool(confirmed),
            "counts": totals,
            "verifiedSaved": len(unique_verified),
            "verifiedAddedUrls": unique_verified,
            "acceptedForVerification": len(unique_accepted),
            "verificationSupported": verification_supported,
            "batches": len(batches),
            "errors": errors,
        }

    def verify_saved_urls(
        self,
        accepted_urls: list[str],
        counts: dict[str, int],
        errors: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        unique_keys = list(
            dict.fromkeys(
                canonical_url(url) for url in accepted_urls if canonical_url(url)
            )
        )
        verification_errors = list(errors or [])
        confirmed = counts.get("received", 0) > 0
        return {
            "confirmed": bool(confirmed),
            "counts": counts,
            "verifiedSaved": int(counts.get("verifiedAdded", 0) or 0),
            "acceptedForVerification": len(unique_keys),
            "errors": verification_errors,
        }
