#!/usr/bin/env python3
"""Probe GenoMeta's local cutover routes without leaving loopback."""

from __future__ import annotations

import argparse
import ipaddress
import json
import sys
from dataclasses import dataclass
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


DEFAULT_BASE_URL = "http://127.0.0.1:8080"


@dataclass(frozen=True)
class ProbeResult:
    path: str
    expected: int
    actual: int | None
    ok: bool
    error: str = ""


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


def _validate_path(path: str) -> str:
    parsed = urlsplit(path)
    if not path.startswith("/") or parsed.scheme or parsed.netloc or parsed.fragment:
        raise ValueError(f"route must be a local absolute path: {path!r}")
    return path


def _status(base: str, path: str, timeout: float) -> tuple[int | None, str]:
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    request = Request(base + path, headers={"Accept": "application/json"})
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
    except ValueError as error:
        parser.error(str(error))
    for result in results:
        label = "PASS" if result.ok else "FAIL"
        observed = str(result.actual) if result.actual is not None else f"no response ({result.error})"
        print(f"{label} GET {result.path}: expected {result.expected}, got {observed}")
    print(json.dumps({"passed": sum(result.ok for result in results), "total": len(results)}))
    return 0 if all(result.ok for result in results) else 1


if __name__ == "__main__":
    sys.exit(main())
