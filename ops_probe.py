#!/usr/bin/env python3
"""Probe GenoMeta's local cutover routes, drift health, 14-day Hot hit rate, and external /healthz endpoints."""

from __future__ import annotations

import argparse
import ipaddress
import json
import os
import sys
from dataclasses import asdict, dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


DEFAULT_BASE_URL = "http://127.0.0.1:8080"
DEFAULT_EXTERNAL_HEALTH_URLS = (
    "https://meta.genotv.net/healthz",
    "https://direct.genotv.net/healthz",
    "https://proxy.genotv.net/healthz",
)
DRIFT_ZERO_COLUMNS = (
    "title_drift",
    "original_language_drift",
    "poster_path_drift",
    "backdrop_path_drift",
    "imdb_id_drift",
    "genres_drift",
    "tags_drift",
    "content_class_drift",
    "tmdb_votes_drift",
    "unprojected_count",
    "unanalyzed_tables",
    "invalid_indexes",
)


@dataclass(frozen=True)
class ProbeResult:
    path: str
    expected: int
    actual: int | None
    ok: bool
    error: str = ""


@dataclass(frozen=True)
class DriftHealthResult:
    ok: bool
    hot_unsynced_meili: int
    max_hot_unsynced: int
    metrics: dict[str, int]
    violations: tuple[str, ...] = ()


@dataclass(frozen=True)
class HotHitRateResult:
    ok: bool
    days: int
    total_queries: int
    hot_queries: int
    hit_rate: float | None
    min_rate: float


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _validate_base(base_url: str) -> str:
    parsed = urlsplit(base_url)
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("base URL must be an unauthenticated loopback http URL")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("base URL must not include a path, query, or fragment")
    try:
        loopback = ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        loopback = False
    if not loopback:
        raise ValueError("base URL host must be a loopback IP address")
    try:
        port = parsed.port or 80
    except ValueError as error:
        raise ValueError("base URL has an invalid port") from error
    host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
    return f"http://{host}:{port}"


def _validate_external_url(url: str) -> str:
    parsed = urlsplit(url)
    if parsed.username or parsed.password or not parsed.hostname:
        raise ValueError(f"invalid health URL: {url!r}")
    if parsed.scheme == "https":
        return url
    if parsed.scheme == "http":
        try:
            is_loopback = ipaddress.ip_address(parsed.hostname).is_loopback
        except ValueError:
            is_loopback = False
        if is_loopback:
            return url
    raise ValueError(f"external health URL must use https (or loopback http for tests): {url!r}")


def _validate_path(path: str) -> str:
    parsed = urlsplit(path)
    if not path.startswith("/") or parsed.scheme or parsed.netloc or parsed.fragment:
        raise ValueError(f"route must be a local absolute path: {path!r}")
    return path


def _status_url(url: str, timeout: float) -> tuple[int | None, str]:
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    request = Request(url, headers={"Accept": "application/json"})
    try:
        with opener.open(request, timeout=timeout) as response:
            return response.status, ""
    except HTTPError as error:
        try:
            return error.code, ""
        finally:
            error.close()
    except (URLError, TimeoutError, OSError) as error:
        return None, str(error)


def _status(base: str, path: str, timeout: float) -> tuple[int | None, str]:
    return _status_url(base + path, timeout)


def _check(base: str, path: str, expected: int, timeout: float) -> ProbeResult:
    actual, error = _status(base, _validate_path(path), timeout)
    return ProbeResult(path, expected, actual, actual == expected, error)


def probe(
    base_url: str = DEFAULT_BASE_URL,
    *,
    health_status: int = 200,
    routes: tuple[tuple[str, int], ...] = (),
    admin_state: str = "disabled",
    metrics_path: str = "/metrics",
    timeout: float = 3.0,
) -> list[ProbeResult]:
    base = _validate_base(base_url)
    if not 0 < timeout <= 30:
        raise ValueError("timeout must be greater than 0 and at most 30 seconds")
    if admin_state not in {"disabled", "enabled"}:
        raise ValueError("admin state must be disabled or enabled")

    checks = [_check(base, "/healthz", health_status, timeout)]
    checks.extend(_check(base, path, status, timeout) for path, status in routes)
    if admin_state == "disabled":
        checks.append(_check(base, "/admin", 404, timeout))
        checks.append(_check(base, "/admin/api/captcha", 404, timeout))
        checks.append(_check(base, "/admin/api/session", 404, timeout))
    else:
        checks.append(_check(base, "/admin", 200, timeout))
        checks.append(_check(base, "/admin/api/captcha", 200, timeout))
        checks.append(_check(base, "/admin/api/session", 401, timeout))
    checks.append(_check(base, metrics_path, 404, timeout))
    return checks


def probe_external_health(
    urls: tuple[str, ...] = DEFAULT_EXTERNAL_HEALTH_URLS,
    *,
    timeout: float = 5.0,
) -> list[ProbeResult]:
    if not 0 < timeout <= 30:
        raise ValueError("timeout must be greater than 0 and at most 30 seconds")
    results: list[ProbeResult] = []
    for raw_url in urls:
        validated = _validate_external_url(raw_url)
        actual, error = _status_url(validated, timeout)
        results.append(ProbeResult(validated, 200, actual, actual == 200, error))
    return results


def check_catalog_drift_health(
    connection: Any,
    *,
    max_hot_unsynced: int = 5000,
) -> DriftHealthResult:
    """Query public.catalog_drift_health and validate zero drift and bounded Meili sync lag."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT * FROM public.catalog_drift_health")
        row = cursor.fetchone()
        columns = [desc[0] for desc in cursor.description] if cursor.description else []
    if row is None:
        return DriftHealthResult(False, 0, max_hot_unsynced, {}, ("catalog_drift_health returned no row",))
    if isinstance(row, dict):
        metrics = {k: int(v or 0) for k, v in row.items()}
    else:
        metrics = {col: int(val or 0) for col, val in zip(columns, row)}
    violations: list[str] = []
    for col in DRIFT_ZERO_COLUMNS:
        if metrics.get(col, 0) != 0:
            violations.append(f"{col}={metrics[col]}")
    hot_unsynced = metrics.get("hot_unsynced_meili", 0)
    if hot_unsynced >= max_hot_unsynced:
        violations.append(f"hot_unsynced_meili={hot_unsynced} >= {max_hot_unsynced}")
    return DriftHealthResult(
        ok=len(violations) == 0,
        hot_unsynced_meili=hot_unsynced,
        max_hot_unsynced=max_hot_unsynced,
        metrics=metrics,
        violations=tuple(violations),
    )


def check_hot_hit_rate(
    connection: Any,
    *,
    days: int = 14,
    min_rate: float = 0.95,
) -> HotHitRateResult:
    """Measure rolling Meilisearch Hot hit rate across real non-empty search queries."""
    if days < 1 or days > 90:
        raise ValueError("days must be between 1 and 90")
    if not 0.0 <= min_rate <= 1.0:
        raise ValueError("min_rate must be between 0.0 and 1.0")
    with connection.cursor() as cursor:
        cursor.execute(
            """SELECT
                 count(*) AS total_queries,
                 count(*) FILTER (WHERE tier_used = 'hot') AS hot_queries
               FROM public.search_query_log
               WHERE created_at >= now() - (%s * interval '1 day')
                 AND btrim(query_norm) <> ''
                 AND tier_used IN ('hot', 'cold')""",
            (days,),
        )
        row = cursor.fetchone()
    if row is None:
        return HotHitRateResult(True, days, 0, 0, None, min_rate)
    if isinstance(row, dict):
        total = int(row.get("total_queries") or 0)
        hot = int(row.get("hot_queries") or 0)
    else:
        total = int(row[0] or 0)
        hot = int(row[1] or 0)
    if total == 0:
        return HotHitRateResult(True, days, 0, 0, None, min_rate)
    rate = hot / total
    return HotHitRateResult(rate >= min_rate, days, total, hot, round(rate, 4), min_rate)


def build_alert_payload(
    *,
    probe_results: list[ProbeResult] = (),
    external_results: list[ProbeResult] = (),
    drift: DriftHealthResult | None = None,
    hot_rate: HotHitRateResult | None = None,
) -> dict[str, Any] | None:
    """Return a structured alert payload if any check breached its threshold, else None."""
    failures: list[str] = []
    for item in (*probe_results, *external_results):
        if not item.ok:
            observed = item.actual if item.actual is not None else item.error
            failures.append(f"GET {item.path} expected={item.expected} got={observed}")
    if drift is not None and not drift.ok:
        failures.extend(f"drift:{v}" for v in drift.violations)
    if hot_rate is not None and not hot_rate.ok:
        failures.append(
            f"hot_hit_rate={hot_rate.hit_rate} < {hot_rate.min_rate} "
            f"(hot={hot_rate.hot_queries}/{hot_rate.total_queries} over {hot_rate.days}d)"
        )
    if not failures:
        return None
    return {
        "service": "genometa",
        "severity": "critical",
        "failure_count": len(failures),
        "failures": failures,
        "drift": asdict(drift) if drift is not None else None,
        "hot_hit_rate": asdict(hot_rate) if hot_rate is not None else None,
    }


def dispatch_alert(
    webhook_url: str,
    payload: dict[str, Any],
    *,
    dry_run: bool = False,
    timeout: float = 5.0,
) -> tuple[bool, str]:
    validated = _validate_external_url(webhook_url)
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    if dry_run:
        return True, f"dry-run alert for {validated}: {body.decode('utf-8')}"
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    request = Request(
        validated,
        data=body,
        method="POST",
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with opener.open(request, timeout=timeout) as response:
            return 200 <= response.status < 300, f"HTTP {response.status}"
    except HTTPError as error:
        try:
            return False, f"HTTP {error.code}"
        finally:
            error.close()
    except (URLError, TimeoutError, OSError) as error:
        return False, str(error)


def _parse_route(value: str) -> tuple[str, int]:
    path, separator, raw_status = value.rpartition("=")
    if not separator:
        raise argparse.ArgumentTypeError("route must use PATH=STATUS")
    status = _parse_status(raw_status)
    try:
        _validate_path(path)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    return path, status


def _parse_status(raw_status: str) -> int:
    try:
        status = int(raw_status)
    except ValueError as error:
        raise argparse.ArgumentTypeError("route status must be an HTTP status code") from error
    if not 100 <= status <= 599:
        raise argparse.ArgumentTypeError("status must be between 100 and 599")
    return status


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--health-status", type=_parse_status, default=200)
    parser.add_argument("--route", action="append", type=_parse_route, default=[], metavar="PATH=STATUS")
    parser.add_argument("--admin-state", choices=("disabled", "enabled"), default="disabled")
    parser.add_argument("--metrics-path", default="/metrics")
    parser.add_argument("--timeout", type=float, default=3.0)
    parser.add_argument("--external-health", action="store_true", help="also probe external /healthz endpoints")
    parser.add_argument("--external-url", action="append", default=[], help="override external /healthz URLs")
    parser.add_argument("--check-db-health", action="store_true", help="query catalog_drift_health and 14-day Hot hit rate via DATABASE_URL")
    parser.add_argument("--max-hot-unsynced", type=int, default=5000)
    parser.add_argument("--hot-rate-days", type=int, default=14)
    parser.add_argument("--min-hot-rate", type=float, default=0.95)
    parser.add_argument("--alert-webhook", default=os.environ.get("GENOMETA_ALERT_WEBHOOK", ""))
    parser.add_argument("--alert-dry-run", action="store_true")
    args = parser.parse_args(argv)

    try:
        results = probe(
            args.base_url,
            health_status=args.health_status,
            routes=tuple(args.route),
            admin_state=args.admin_state,
            metrics_path=args.metrics_path,
            timeout=args.timeout,
        )
        external_results: list[ProbeResult] = []
        if args.external_health or args.external_url:
            urls = tuple(args.external_url) if args.external_url else DEFAULT_EXTERNAL_HEALTH_URLS
            external_results = probe_external_health(urls, timeout=max(args.timeout, 5.0))
    except ValueError as error:
        parser.error(str(error))

    drift_res: DriftHealthResult | None = None
    hot_rate_res: HotHitRateResult | None = None
    if args.check_db_health:
        database_url = os.environ.get("DATABASE_URL", "")
        if not database_url:
            parser.error("DATABASE_URL must be set for --check-db-health")
        import psycopg

        with psycopg.connect(database_url) as conn:
            drift_res = check_catalog_drift_health(conn, max_hot_unsynced=args.max_hot_unsynced)
            hot_rate_res = check_hot_hit_rate(conn, days=args.hot_rate_days, min_rate=args.min_hot_rate)

    all_http = [*results, *external_results]
    for result in all_http:
        label = "PASS" if result.ok else "FAIL"
        observed = str(result.actual) if result.actual is not None else f"no response ({result.error})"
        print(f"{label} GET {result.path}: expected {result.expected}, got {observed}")

    alert = build_alert_payload(
        probe_results=results,
        external_results=external_results,
        drift=drift_res,
        hot_rate=hot_rate_res,
    )
    if alert is not None and (args.alert_webhook or args.alert_dry_run):
        target = args.alert_webhook or "https://alerts.genotv.net/hook"
        dispatched, detail = dispatch_alert(target, alert, dry_run=args.alert_dry_run)
        print(f"ALERT {'SENT' if dispatched else 'FAILED'}: {detail}")

    summary: dict[str, Any] = {
        "passed": sum(result.ok for result in all_http),
        "total": len(all_http),
    }
    if drift_res is not None:
        summary["drift"] = asdict(drift_res)
    if hot_rate_res is not None:
        summary["hot_hit_rate"] = asdict(hot_rate_res)
    print(json.dumps(summary))
    return 0 if alert is None else 1


if __name__ == "__main__":
    sys.exit(main())
