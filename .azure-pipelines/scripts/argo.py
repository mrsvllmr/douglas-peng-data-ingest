r"""Provide utility functions for the ArgoCD REST API used by the ADO pipelines.

Covered operations:
    - trigger_sync  - POST sync with a specific revision (supports prune + force)
    - wait_for_sync - poll until Synced + Healthy (or raises on timeout/degraded)
    - wait_for_job  - poll the resource tree for Job completion
    - fetch_pod_logs - stream pod logs from an Application
    - run_sync      - convenience wrapper: sync + wait + job + logs

Environment variables required:
  ARGO_API_TOKEN    - Bearer token with app sync rights
  ARGO_API_URL      - Base URL, e.g. https://deploy.douglas.group

Usage example (pr.yaml step):
  python .azure-pipelines/scripts/argo.py run-sync \
      --app-name prefect-connector-hello-pr-42 \
      --revision abc123

  python .azure-pipelines/scripts/argo.py sync \
      --app-name prefect-connector-hello-pr-42 --revision abc123
  python .azure-pipelines/scripts/argo.py wait-for-sync \
      --app-name prefect-connector-hello-pr-42
  python .azure-pipelines/scripts/argo.py wait-for-job \
      --app-name prefect-connector-hello-pr-42
  python .azure-pipelines/scripts/argo.py print-logs \
      --app-name prefect-connector-hello-pr-42
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from typing import TYPE_CHECKING, Any

import requests

if TYPE_CHECKING:
    from argparse import _SubParsersAction

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
)
logger = logging.getLogger(__name__)

_HTTP_NOT_FOUND = 404
_RUN_SYNC_MAX_ATTEMPTS = 3

_PREFECT_URL_REWRITES = (
    (
        "http://prefect-server.prefect-stg.svc.cluster.local:4200",
        "https://prefect-stg.svc.dglecom.net",
    ),
    (
        "http://prefect-server.prefect-prd.svc.cluster.local:4200",
        "https://prefect.svc.dglecom.net",
    ),
)


def _rewrite_prefect_urls(text: str) -> str:
    for internal, public in _PREFECT_URL_REWRITES:
        text = text.replace(internal, public)
    return text


class ArgoError(Exception):
    """Raised when an ArgoCD operation fails non-fatally (sync, job, timeout).

    Callers can catch this to perform cleanup (e.g. fetch logs) before
    deciding whether to retry or exit.
    """


def _session() -> requests.Session:
    """Create an authenticated requests session for the ArgoCD API.

    Reads ARGO_API_TOKEN and ARGO_API_URL from the environment and
    attaches the bearer token as a default header. Stores the base URL as
    a dynamic attribute ``base_url`` on the session for use with :func:`_url`.

    Returns:
        Authenticated :class:`requests.Session` with ``base_url`` set.

    Raises:
        KeyError: If ARGO_API_TOKEN is not set.

    """
    token = os.environ["ARGO_API_TOKEN"]
    base_url = os.environ.get("ARGO_API_URL", "https://deploy.douglas.group").rstrip(
        "/",
    )
    s = requests.Session()
    s.headers.update(
        {"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    s.base_url = base_url  # type: ignore[attr-defined]
    return s


def _url(session: requests.Session, path: str) -> str:
    """Build a full URL by joining the session base URL with a path.

    Args:
        session: Authenticated session with a ``base_url`` attribute.
        path: API path to append (e.g. ``"/api/v1/applications/my-app"``).

    Returns:
        Full URL string.

    """
    return session.base_url + path  # type: ignore[attr-defined]


def _get_app(
    session: requests.Session,
    app_name: str,
    app_namespace: str | None = None,
) -> dict[str, Any] | None:
    """Fetch a single ArgoCD Application by name.

    Args:
        session: Authenticated ArgoCD API session.
        app_name: Name of the ArgoCD Application.
        app_namespace: Optional namespace override for the Application.

    Returns:
        Application resource dict, or ``None`` if not found (HTTP 404).

    Raises:
        requests.HTTPError: For non-404 error responses.

    """
    params = {"appNamespace": app_namespace} if app_namespace else {}
    resp = session.get(
        _url(session, f"/api/v1/applications/{app_name}"),
        params=params,
    )
    if resp.status_code == _HTTP_NOT_FOUND:
        return None
    resp.raise_for_status()
    return resp.json()


def _wait_for_idle(
    app_name: str,
    timeout: int = 120,
    poll_interval: int = 10,
    app_namespace: str | None = None,
) -> None:
    """Block until the Application has no sync operation in progress.

    Checks ``operationState.phase``; if ``"Running"`` or ``"Terminating"``,
    polls until the operation settles or the timeout is exceeded.

    Args:
        app_name: Name of the ArgoCD Application to check.
        timeout: Maximum seconds to wait for the app to become idle.
        poll_interval: Seconds between polling attempts.
        app_namespace: Optional namespace override for the Application.

    Raises:
        SystemExit: Exits with code 1 if the Application is not found or
            does not become idle within ``timeout`` seconds.

    """
    session = _session()
    app = _get_app(session, app_name, app_namespace)
    if app is None:
        logger.error("❌ Application '%s' not found.", app_name)
        sys.exit(1)
    phase = app.get("status", {}).get("operationState", {}).get("phase", "")
    if phase not in ("Running", "Terminating"):
        return  # Already idle - nothing to wait for
    logger.info(
        "⏸️  Application '%s' already has an operation in progress (phase=%s),"
        " waiting for it to settle ...",
        app_name,
        phase,
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(poll_interval)
        app = _get_app(session, app_name, app_namespace)
        if app is None:
            logger.error(
                "❌ Application '%s' disappeared while waiting for idle.",
                app_name,
            )
            sys.exit(1)
        phase = app.get("status", {}).get("operationState", {}).get("phase", "")
        logger.info("   Current phase: %s", phase)
        if phase not in ("Running", "Terminating"):
            logger.info("✅ Application '%s' is now idle (phase=%s).", app_name, phase)
            return
    logger.error(
        "❌ Application '%s' did not become idle within %ds.",
        app_name,
        timeout,
    )
    sys.exit(1)


def _get_source_count(
    session: requests.Session,
    app_name: str,
    app_namespace: str | None = None,
) -> int:
    """Return the number of sources defined on an Application.

    Multi-source Applications use ``spec.sources`` (list), while single-source
    Applications use ``spec.source`` (object).  Returns ``1`` when the
    Application uses the singular ``source`` field or cannot be fetched.

    Args:
        session: Authenticated ArgoCD API session.
        app_name: Name of the ArgoCD Application.
        app_namespace: Optional namespace override for the Application.

    Returns:
        Number of sources (``len(spec.sources)``) or ``1`` for single-source apps.

    """
    app = _get_app(session, app_name, app_namespace)
    if app is None:
        return 1
    sources = app.get("spec", {}).get("sources")
    if sources and isinstance(sources, list):
        return len(sources)
    return 1


def trigger_sync(
    app_name: str,
    revision: str,
    *,
    prune: bool = False,
    force: bool = False,
    app_namespace: str | None = None,
) -> None:
    """Trigger a sync for the given Application at a specific git revision.

    For **multi-source** Applications the ArgoCD sync API requires
    ``revisions`` (a list of revisions, one per source) and
    ``sourcePositions`` (a list of 1-based source indices) instead of the
    single ``revision`` field.  This function auto-detects multi-source apps
    and builds the correct request body so that every source is pinned to the
    requested revision.

    By default ``prune`` is False; set True to allow ArgoCD to remove resources
    that are no longer present in the Git repo (useful to clear renamed/leftover
    PrefectDeployment resources in PR overlays).

    ``force`` instructs ArgoCD to replace live resources (``kubectl replace
    --force``) even when the Application is already ``Synced``. This is the
    recommended way to re-run a completed Job without needing direct delete
    permissions on the Kubernetes cluster.

    Args:
        app_name: Name of the ArgoCD Application to sync.
        revision: Git revision (SHA or branch) to sync to.
        prune: Whether to enable pruning of removed resources.
        force: Whether to force-replace live resources (recreates completed Jobs).
        app_namespace: Optional namespace override for the Application.

    Raises:
        SystemExit: Exits with code 1 on a non-2xx HTTP response.

    """
    session = _session()
    source_count = _get_source_count(session, app_name, app_namespace)

    logger.info(
        "⏫ Triggering sync of '%s' at revision %s "
        "(prune=%s, force=%s, sources=%d) ...",
        app_name,
        revision,
        prune,
        force,
        source_count,
    )

    body: dict[str, Any] = {"prune": prune, "dryRun": False, "force": force}

    if source_count > 1:
        # Multi-source: pin every source to the same revision.
        body["revisions"] = [revision] * source_count
        body["sourcePositions"] = list(range(1, source_count + 1))
    else:
        body["revision"] = revision

    params = {"appNamespace": app_namespace} if app_namespace else {}
    resp = session.post(
        _url(session, f"/api/v1/applications/{app_name}/sync"),
        json=body,
        params=params,
    )
    if not resp.ok:
        msg = f"Sync trigger failed (HTTP {resp.status_code}): {resp.text}"
        logger.error("❌ %s", msg)
        raise ArgoError(msg)
    logger.info("✅ Sync triggered.")


def wait_for_sync(
    app_name: str,
    timeout: int = 300,
    poll_interval: int = 15,
    app_namespace: str | None = None,
    started_after: str = "",
) -> None:
    """Poll until the Application is Synced + Healthy.

    First waits for a *new* sync operation to register by comparing
    ``operationState.startedAt`` against ``started_after`` (the timestamp
    captured before :func:`trigger_sync` was called). This prevents
    short-circuiting on the *previous* operation's stale ``Succeeded`` phase,
    which ArgoCD preserves until the new operation registers.

    Also accepts ``Synced`` + ``phase=Succeeded`` as a terminal state (used
    for Job-backed Applications where health is checked separately by
    :func:`wait_for_job`).

    Args:
        app_name: Name of the ArgoCD Application to watch.
        timeout: Maximum seconds to wait before giving up.
        poll_interval: Seconds between polling attempts.
        app_namespace: Optional namespace override for the Application.
        started_after: ``operationState.startedAt`` value from before the sync
            was triggered. Phase 1 only exits once a newer timestamp is seen,
            guaranteeing the new operation has registered.

    Raises:
        SystemExit: Exits with code 1 on timeout, ``Degraded`` health, or
            ``Failed`` operation phase.

    """
    logger.info("⏳ Waiting for '%s' to reach Synced + Healthy ...", app_name)
    session = _session()
    deadline = time.time() + timeout

    # Phase 1: block until a NEW sync operation has registered. We require both
    # a changed startedAt timestamp (proves this is a different operation from the
    # one captured before trigger_sync) and an active phase. Checking only phase
    # is insufficient because ArgoCD retains the previous operation's Succeeded
    # phase until the new operation begins, causing a false early exit.
    active_phases = {"Running", "Succeeded", "Failed", "Error"}
    logger.info("   Waiting for new sync operation to register ...")
    while time.time() < deadline:
        app = _get_app(session, app_name, app_namespace)
        if app is None:
            msg = f"Application '{app_name}' disappeared during wait."
            logger.error("❌ %s", msg)
            raise ArgoError(msg)
        phase = app.get("status", {}).get("operationState", {}).get("phase", "")
        op_state = app.get("status", {}).get("operationState", {})
        started_at = op_state.get("startedAt", "")
        if phase in active_phases and started_at != started_after:
            logger.info("   New sync operation started (phase=%s).", phase)
            break
        time.sleep(poll_interval)
    else:
        msg = f"'{app_name}' sync operation did not start within {timeout}s."
        logger.error("❌ %s", msg)
        raise ArgoError(msg)

    # Phase 2: wait for the operation to reach a terminal state.
    while time.time() < deadline:
        app = _get_app(session, app_name, app_namespace)
        if app is None:
            msg = f"Application '{app_name}' disappeared during wait."
            logger.error("❌ %s", msg)
            raise ArgoError(msg)
        sync_status = app.get("status", {}).get("sync", {}).get("status", "Unknown")
        health_status = app.get("status", {}).get("health", {}).get("status", "Unknown")
        phase = app.get("status", {}).get("operationState", {}).get("phase", "")
        logger.info(
            "   sync=%s  health=%s  phase=%s",
            sync_status,
            health_status,
            phase,
        )
        if sync_status == "Synced" and health_status == "Healthy":
            logger.info("✅ '%s' is Synced + Healthy.", app_name)
            return
        # Sync operation done - resources applied; Job health checked by wait_for_job
        if sync_status == "Synced" and phase == "Succeeded":
            logger.info(
                "✅ '%s' sync operation completed (health=%s).",
                app_name,
                health_status,
            )
            return
        # Sync operation succeeded but app remains OutOfSync: the requested revision
        # is older than the app's current target (stale retry scenario). Health=Healthy
        # means the Job is running; Health=Missing means pods were cleaned up by TTL.
        # In both cases the operation itself completed — hand off to wait_for_job.
        if phase == "Succeeded" and health_status in ("Healthy", "Missing"):
            logger.warning(
                "⚠️  '%s' sync phase=Succeeded but sync=%s (health=%s) — "
                "revision may be stale relative to app target. "
                "Proceeding to job validation.",
                app_name,
                sync_status,
                health_status,
            )
            return
        if health_status == "Degraded" or phase == "Failed":
            detail = app.get("status", {}).get("operationState", {}).get("message", "")
            msg = f"'{app_name}' is {health_status}/{phase}: {detail}"
            logger.error("❌ %s", msg)
            raise ArgoError(msg)
        time.sleep(poll_interval)
    msg = f"'{app_name}' did not reach Synced+Healthy within {timeout}s."
    logger.error("❌ %s", msg)
    raise ArgoError(msg)


def wait_for_job(
    app_name: str,
    timeout: int = 1800,
    poll_interval: int = 20,
    app_namespace: str | None = None,
) -> None:
    """Poll the ArgoCD resource tree until the backing Job succeeds or fails.

    Args:
        app_name: Name of the ArgoCD Application whose Job to watch.
        timeout: Maximum seconds to wait before giving up.
        poll_interval: Seconds between polling attempts.
        app_namespace: Optional namespace override for the Application.

    Raises:
        SystemExit: Exits with code 1 if the Job fails or times out.

    """
    logger.info("⏳ Waiting for test Job in '%s' to complete ...", app_name)
    session = _session()
    deadline = time.time() + timeout
    tree_params = {"appNamespace": app_namespace} if app_namespace else {}
    while time.time() < deadline:
        resp = session.get(
            _url(session, f"/api/v1/applications/{app_name}/resource-tree"),
            params=tree_params,
        )
        resp.raise_for_status()
        tree = resp.json()
        for node in tree.get("nodes", []):
            if node.get("kind") == "Job" and node.get("group") == "batch":
                health = node.get("health", {}).get("status", "Unknown")
                # Fetch live status for the Job resource
                resource_params: dict[str, Any] = {
                    "namespace": node["namespace"],
                    "resourceName": node["name"],
                    "version": "v1",
                    "group": "batch",
                    "kind": "Job",
                }
                if app_namespace:
                    resource_params["appNamespace"] = app_namespace
                resource_resp = session.get(
                    _url(session, f"/api/v1/applications/{app_name}/resource"),
                    params=resource_params,
                )
                if resource_resp.ok:
                    manifest = json.loads(
                        resource_resp.json().get("manifest", "{}"),
                    )
                    job_status = manifest.get("status", {})
                    succeeded = job_status.get("succeeded", 0)
                    failed = job_status.get("failed", 0)
                    active = job_status.get("active", 0)
                    logger.info(
                        "   Job status: succeeded=%d failed=%d active=%d health=%s",
                        succeeded,
                        failed,
                        active,
                        health,
                    )
                    if succeeded > 0:
                        logger.info("✅ Test Job completed successfully.")
                        return
                    if failed > 0:
                        msg = f"Test Job in '{app_name}' failed."
                        logger.error("❌ %s", msg)
                        raise ArgoError(msg)
        time.sleep(poll_interval)
    msg = f"Test Job in '{app_name}' did not complete within {timeout}s."
    logger.error("❌ %s", msg)
    raise ArgoError(msg)


def fetch_pod_logs(
    app_name: str,
    tail_lines: int = 500,
    app_namespace: str | None = None,
) -> None:
    """Fetch and print logs from all pods in an ArgoCD application.

    Args:
        app_name: Name of the ArgoCD Application whose pod logs to fetch.
        tail_lines: Number of log lines to retrieve from the tail of each pod.
        app_namespace: Optional namespace override for the Application.

    """
    logger.info("📋 Fetching pod logs for '%s' ...", app_name)
    session = _session()
    tree_params = {"appNamespace": app_namespace} if app_namespace else {}
    resp = session.get(
        _url(session, f"/api/v1/applications/{app_name}/resource-tree"),
        params=tree_params,
    )
    if not resp.ok:
        logger.warning("⚠️  Could not get resource tree (%d)", resp.status_code)
        return
    pods = [n for n in resp.json().get("nodes", []) if n.get("kind") == "Pod"]
    if not pods:
        logger.info("   No pods found.")
        return
    for pod in pods:
        logger.info(
            "\n%s\n📦 Pod: %s\n%s",
            "=" * 60,
            pod["name"],
            "=" * 60,
        )
        log_params: dict[str, Any] = {
            "namespace": pod["namespace"],
            "podName": pod["name"],
            "follow": "false",
            "tailLines": tail_lines,
        }
        if app_namespace:
            log_params["appNamespace"] = app_namespace
        logs_resp = session.get(
            _url(session, f"/api/v1/applications/{app_name}/logs"),
            params=log_params,
            stream=True,
        )
        if not logs_resp.ok:
            logger.warning(
                "   ⚠️  Could not fetch logs (%d)",
                logs_resp.status_code,
            )
            continue
        for raw in logs_resp.iter_lines():
            if raw:
                try:
                    content = json.loads(raw).get("result", {}).get("content", "")
                    if content:
                        logger.info("%s", _rewrite_prefect_urls(content))
                except json.JSONDecodeError:
                    logger.info(
                        "%s",
                        raw.decode() if isinstance(raw, bytes) else raw,
                    )


def _fetch_logs_safe(app_name: str, app_namespace: str | None) -> None:
    """Best-effort pod-log fetch; logs a warning on any error (pods may be gone)."""
    try:
        fetch_pod_logs(app_name, app_namespace=app_namespace)
    except Exception as exc:  # noqa: BLE001
        logger.warning("⚠️  Could not fetch pod logs: %s", exc)


def run_sync(
    app_name: str,
    revision: str,
    *,
    prune: bool = True,
    app_namespace: str | None = None,
    retry_delay: int = 15,
) -> None:
    """Sync an Application and wait for the Job to complete, then print logs.

    Convenience wrapper that chains the following operations:
    1. Trigger a sync at ``revision`` with ``force=True`` (prune-enabled by default).
       Force-replacing the Job ensures it is recreated even when the Application is
       already ``Synced`` (e.g. a previously completed Job still exists in the cluster).
    2. Wait up to 900 s for the Application to reach Synced + Healthy.
    3. Wait up to 1800 s for the backing Job to succeed.
    4. Fetch and print pod logs.

    On failure at any step, pod logs are fetched immediately (before the pods
    disappear), then up to ``_RUN_SYNC_MAX_ATTEMPTS - 1`` retries are attempted
    after ``retry_delay`` seconds. If all attempts fail the process exits with code 1.

    Args:
        app_name: Name of the ArgoCD Application.
        revision: Git revision to sync to.
        prune: Whether to enable pruning of removed resources (default True).
        app_namespace: Optional namespace override for the Application.
        retry_delay: Seconds to wait between a failed attempt and the retry.

    """
    logger.info("🔄 Starting run-sync for '%s' at revision %s ...", app_name, revision)

    for attempt in range(_RUN_SYNC_MAX_ATTEMPTS):
        if attempt > 0:
            logger.info("⏳ Waiting %ds before retry ...", retry_delay)
            time.sleep(retry_delay)
            _wait_for_idle(app_name, app_namespace=app_namespace)
        else:
            _wait_for_idle(app_name, app_namespace=app_namespace)

        session = _session()
        app = _get_app(session, app_name, app_namespace)
        prev_started_at = (
            (app or {}).get("status", {}).get("operationState", {}).get("startedAt", "")
        )
        live_revision = (
            (app or {}).get("status", {}).get("sync", {}).get("revision", "")
        )
        if live_revision and live_revision != revision:
            logger.warning(
                "⚠️  Requested revision %.12s differs from current %.12s"
                " — app may be ahead; sync will proceed but may stay OutOfSync.",
                revision,
                live_revision,
            )

        try:
            trigger_sync(
                app_name,
                revision,
                prune=prune,
                force=True,
                app_namespace=app_namespace,
            )
            wait_for_sync(
                app_name,
                timeout=900,
                app_namespace=app_namespace,
                started_after=prev_started_at,
            )
            wait_for_job(app_name, timeout=1800, app_namespace=app_namespace)
        except ArgoError:
            logger.exception(
                "❌ Attempt %d/%d failed. Fetching logs before %s ...",
                attempt + 1,
                _RUN_SYNC_MAX_ATTEMPTS,
                "retry" if attempt < _RUN_SYNC_MAX_ATTEMPTS - 1 else "exit",
            )
            _fetch_logs_safe(app_name, app_namespace)
            if attempt == _RUN_SYNC_MAX_ATTEMPTS - 1:
                sys.exit(1)
            continue  # proceed to retry

        # Success — fetch logs and return.
        _fetch_logs_safe(app_name, app_namespace)
        return


def _add_control_subparsers(sub: _SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register all subcommands on the given subparsers object.

    Args:
        sub: Argparse subparsers action to register commands on.

    """
    p = sub.add_parser("sync")
    p.add_argument("--app-name", required=True)
    p.add_argument("--revision", required=True)
    p.add_argument(
        "--prune",
        action="store_true",
        help=("Enable prune during sync to remove resources no longer present in Git"),
    )
    p.add_argument("--app-namespace", default=None)

    p = sub.add_parser("wait-for-sync")
    p.add_argument("--app-name", required=True)
    p.add_argument("--timeout", type=int, default=300)
    p.add_argument("--poll-interval", type=int, default=15)
    p.add_argument("--app-namespace", default=None)

    p = sub.add_parser("wait-for-job")
    p.add_argument("--app-name", required=True)
    p.add_argument("--timeout", type=int, default=1800)
    p.add_argument("--poll-interval", type=int, default=20)
    p.add_argument("--app-namespace", default=None)

    p = sub.add_parser("print-logs")
    p.add_argument("--app-name", required=True)
    p.add_argument("--tail-lines", type=int, default=500)
    p.add_argument("--app-namespace", default=None)

    p = sub.add_parser("run-sync")
    p.add_argument("--app-name", required=True)
    p.add_argument("--revision", required=True)
    p.add_argument("--no-prune", action="store_true")
    p.add_argument("--app-namespace", default=None)


def _build_parser() -> argparse.ArgumentParser:
    """Build and return the CLI argument parser with all subcommands.

    Returns:
        Fully configured :class:`argparse.ArgumentParser`.

    """
    parser = argparse.ArgumentParser(
        description="ArgoCD REST API helper for ADO pipelines",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    _add_control_subparsers(sub)
    return parser


def _dispatch_sync(args: argparse.Namespace) -> None:
    """Dispatch sync args to :func:`trigger_sync`."""
    try:
        trigger_sync(
            args.app_name,
            args.revision,
            prune=bool(getattr(args, "prune", False)),
            app_namespace=args.app_namespace,
        )
    except ArgoError:
        sys.exit(1)


def _dispatch_wait_for_sync(args: argparse.Namespace) -> None:
    """Dispatch wait-for-sync args to :func:`wait_for_sync`."""
    try:
        wait_for_sync(
            args.app_name, args.timeout, args.poll_interval, args.app_namespace,
        )
    except ArgoError:
        sys.exit(1)


def _dispatch_wait_for_job(args: argparse.Namespace) -> None:
    """Dispatch wait-for-job args to :func:`wait_for_job`."""
    try:
        wait_for_job(
            args.app_name,
            args.timeout,
            args.poll_interval,
            args.app_namespace,
        )
    except ArgoError:
        sys.exit(1)


def _dispatch_print_logs(args: argparse.Namespace) -> None:
    """Dispatch print-logs args to :func:`fetch_pod_logs`."""
    fetch_pod_logs(args.app_name, args.tail_lines, args.app_namespace)


def _dispatch_run_sync(args: argparse.Namespace) -> None:
    """Dispatch run-sync args to :func:`run_sync`."""
    run_sync(
        args.app_name,
        args.revision,
        prune=not args.no_prune,
        app_namespace=args.app_namespace,
    )


_COMMAND_DISPATCH = {
    "sync": _dispatch_sync,
    "wait-for-sync": _dispatch_wait_for_sync,
    "wait-for-job": _dispatch_wait_for_job,
    "print-logs": _dispatch_print_logs,
    "run-sync": _dispatch_run_sync,
}


def main() -> None:
    """Parse CLI arguments and dispatch to the appropriate ArgoCD API function."""
    args = _build_parser().parse_args()
    _COMMAND_DISPATCH[args.command](args)


if __name__ == "__main__":
    main()
