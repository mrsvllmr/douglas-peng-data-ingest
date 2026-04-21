r"""Deploy Prefect blocks for a specific connector.

Detects required environment variables via AST-based source analysis, loads them
from Google Cloud Secret Manager (production) or interactive prompts (development),
and then executes the connector's ``blocks.py`` module to register the blocks with
the Prefect API.

Features:
    - AST parsing detects both static and dynamic (f-string) ``os.environ`` calls.
    - Development mode: interactive prompts or ``.env`` file loading.
    - Production mode: automatic secret loading via :mod:`secret_manager`.
    - Smart environment detection based on ``PREFECT_API_URL``.

Usage::

    # Development (interactive prompts)
    python deploy_blocks.py --blocks-path connectors/adjust/blocks.py

    # Production (service account)
    python deploy_blocks.py --blocks-path connectors/funnel/blocks.py \\
        --key-file "$B64_SA_KEY"

    # Pipeline (environment variables already set)
    python deploy_blocks.py --blocks-path connectors/tagetik/blocks.py

"""

from __future__ import annotations

import argparse
import ast
import builtins
import importlib.util
import logging
import os
import re
import sys
from pathlib import Path

from prefect.settings import PREFECT_API_URL

# Configure root logger before any library import can call logging.basicConfig()
_root = logging.getLogger()
_root.setLevel(logging.INFO)

for _h in list(_root.handlers):
    _root.removeHandler(_h)

_console = logging.StreamHandler(sys.stdout)
_console.setLevel(logging.INFO)
_console.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
_root.addHandler(_console)

logger = logging.getLogger(__name__)

try:
    import questionary

    _HAS_QUESTIONARY = True
except ImportError:
    _HAS_QUESTIONARY = False

_SCRIPT_DIR = Path(__file__).parent.resolve()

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


class _UrlRewritingWriter:
    """Wraps a file-like writer and rewrites internal Prefect cluster URLs."""

    def __init__(self, wrapped: object) -> None:
        self._wrapped = wrapped

    def write(self, text: str) -> int:
        return self._wrapped.write(_rewrite_prefect_urls(text))  # type: ignore[union-attr]

    def flush(self) -> None:
        self._wrapped.flush()  # type: ignore[union-attr]

    def __getattr__(self, name: str) -> object:
        return getattr(self._wrapped, name)

if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

try:
    from secret_manager import (
        build_arg_parser,
        decode_secret,
        read_secret,
    )
    from secret_manager import (
        initialise as initialise_secret_manager,
    )

    _HAS_SECRET_MANAGER = True
except ImportError:
    _HAS_SECRET_MANAGER = False
    logger.warning("secret_manager module not available - Secret Manager disabled.")


def is_development_environment() -> bool:
    """Return ``True`` when running in a local development environment.

    Heuristic: ``PREFECT_API_URL`` is unset, points to *localhost*, or
    contains ``prefect-dev``.
    """
    try:
        url = PREFECT_API_URL.value()
    except (AttributeError, ValueError):
        return True

    if not url:
        return True

    url_lower = url.lower()
    return any(tag in url_lower for tag in ("localhost", "prefect-dev"))


def extract_env_vars_from_file(file_path: Path) -> list[str]:
    """Return a sorted list of environment variables referenced in *file_path*.

    Detects both static patterns (``os.environ.get("VAR")``/``decode_secret("VAR")``)
    and dynamic patterns (f-strings expanded inside ``for`` loops).
    """
    content = file_path.read_text()
    env_vars: set[str] = set()

    static_re = (
        r'(?:os\.environ\.get|os\.getenv|decode_secret)\(\s*["\']([A-Z][A-Z0-9_]*)["\']'
    )
    env_vars.update(re.findall(static_re, content))

    try:
        env_vars.update(_extract_dynamic_env_vars(content))
    except (SyntaxError, ValueError) as exc:
        logger.warning("Could not parse dynamic variables: %s", exc)

    _excluded = {"PREFECT_API_URL"}
    filtered_vars = {v for v in env_vars if "__" not in v}

    if len(env_vars) != len(filtered_vars):
        placeholders = env_vars - filtered_vars
        logger.debug(
            "Filtered %d unresolved placeholder variable(s): %s",
            len(placeholders),
            ", ".join(sorted(placeholders)),
        )

    return sorted(filtered_vars - _excluded)


def _extract_dynamic_env_vars(content: str) -> set[str]:
    """Expand f-string based environment variable calls.

    Parses Python source code to find environment variable references inside
    f-strings, particularly within for loops where variable names are constructed
    dynamically.

    Args:
        content: Python source code as a string.

    Returns:
        Set of environment variable names found in dynamic contexts.

    """
    try:
        tree = ast.parse(content)
    except SyntaxError:
        return set()

    ctx = _extract_code_context(tree)
    env_vars: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.For) and isinstance(node.target, ast.Name):
            loop_var = node.target.id
            loop_values = (
                ctx.get(node.iter.id, []) if isinstance(node.iter, ast.Name) else []
            )

            if isinstance(loop_values, list) and loop_values:
                for value in loop_values:
                    iter_ctx = ctx.copy()
                    iter_ctx[loop_var] = value

                    for stmt in node.body:
                        if (
                            isinstance(stmt, ast.Assign)
                            and len(stmt.targets) == 1
                            and isinstance(stmt.targets[0], ast.Name)
                            and isinstance(stmt.value, ast.Constant)
                            and isinstance(stmt.value.value, str)
                        ):
                            iter_ctx[stmt.targets[0].id] = stmt.value.value

                    for child in ast.walk(node):
                        env_vars.update(_env_vars_from_call(child, iter_ctx))

        if isinstance(node, ast.Call):
            env_vars.update(_env_vars_from_call(node, ctx))

    return env_vars


def _env_vars_from_call(node: ast.AST, ctx: dict[str, str | list[str]]) -> set[str]:
    """Extract environment variable names from function calls with f-string arguments.

    Args:
        node: AST node to analyze.
        ctx: Context dictionary mapping variable names to their values.

    Returns:
        Set of environment variable names extracted from the call.

    """
    if not isinstance(node, ast.Call) or not _is_env_call(node):
        return set()

    if node.args and isinstance(node.args[0], ast.JoinedStr):
        return _expand_fstring(node.args[0], ctx)

    return set()


def _is_env_call(node: ast.Call) -> bool:
    """Check if AST node is an environment variable access call.

    Recognizes: os.getenv(), os.environ.get(), and decode_secret().

    Args:
        node: AST Call node to check.

    Returns:
        True if the node is an environment variable access call.

    """
    func = node.func

    if isinstance(func, ast.Attribute):
        # os.getenv(…)
        if (
            isinstance(func.value, ast.Name)
            and func.value.id == "os"
            and func.attr == "getenv"
        ):
            return True
        # os.environ.get(…)
        if (
            isinstance(func.value, ast.Attribute)
            and isinstance(func.value.value, ast.Name)
            and func.value.value.id == "os"
            and func.value.attr == "environ"
            and func.attr == "get"
        ):
            return True
    elif isinstance(func, ast.Name) and func.id == "decode_secret":
        return True

    return False


def _extract_code_context(tree: ast.AST) -> dict[str, str | list[str]]:
    """Extract variable assignments from AST for context resolution.

    Collects top-level string constants and list literals to resolve
    variable references in f-strings.

    Args:
        tree: Parsed AST tree.

    Returns:
        Dictionary mapping variable names to their assigned values.

    """
    ctx: dict[str, str | list[str]] = {}

    for node in ast.walk(tree):
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not isinstance(target, ast.Name):
            continue

        if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            ctx[target.id] = node.value.value
        elif isinstance(node.value, ast.List):
            values = [
                str(e.value) for e in node.value.elts if isinstance(e, ast.Constant)
            ]
            if values:
                ctx[target.id] = values

    return ctx


def _expand_fstring(
    fstring: ast.JoinedStr,
    ctx: dict[str, str | list[str]],
) -> set[str]:
    """Expand f-string AST node into concrete environment variable names.

    Args:
        fstring: AST JoinedStr node representing an f-string.
        ctx: Context dictionary with variable values for substitution.

    Returns:
        Set containing the expanded variable name if valid, empty set otherwise.

    """
    result = ""
    for part in fstring.values:
        if isinstance(part, ast.Constant):
            result += str(part.value)
        elif isinstance(part, ast.FormattedValue) and isinstance(part.value, ast.Name):
            name = part.value.id
            result += str(ctx[name]) if name in ctx else f"__{name.upper()}__"

    if result and result[0].isupper() and "_" in result:
        return {result}
    return set()


def _env_var_to_secret_name(env_var: str) -> str:
    """Convert environment variable name to Secret Manager format.

    Transforms UPPER_SNAKE_CASE to lower-kebab-case for Secret Manager naming.

    Args:
        env_var: Environment variable name in UPPER_SNAKE_CASE.

    Returns:
        Secret name in lower-kebab-case format.

    """
    return env_var.lower().replace("_", "-")


def load_secrets_into_environment(required_vars: list[str]) -> None:
    """Load required secrets from Secret Manager into environment variables.

    Fetches each required secret from Google Cloud Secret Manager and sets
    it as an environment variable. Skips variables that are already set.
    Logs summary statistics of loaded, skipped, and failed secrets.

    Args:
        required_vars: List of environment variable names to load.

    """
    logger.info("")
    logger.info("=" * 70)
    logger.info("PRODUCTION MODE - Loading secrets from Secret Manager")
    logger.info("=" * 70)
    logger.info("")

    loaded = skipped = failed = 0

    for var in required_vars:
        if os.environ.get(var):
            skipped += 1
            continue

        secret_name = _env_var_to_secret_name(var)
        try:
            value = read_secret(secret_name, required=False)
            if value:
                os.environ[var] = value
                logger.info("  loaded  %s", var)
                loaded += 1
            else:
                logger.warning("  missing %s (secret: %s)", var, secret_name)
                failed += 1
        except (ValueError, KeyError, OSError) as exc:
            logger.warning("  failed  %s (%s)", var, type(exc).__name__)
            failed += 1

    logger.info("")
    logger.info(
        "Summary: %d loaded, %d already set, %d not found",
        loaded,
        skipped,
        failed,
    )
    logger.info("=" * 70)
    logger.info("")


def prompt_for_environment_variables(required_vars: list[str]) -> None:
    """Interactively configure missing environment variables in development mode.

    Provides three options: interactive prompt, .env file loading, or display list.
    Uses questionary library for user interaction.

    Args:
        required_vars: List of environment variable names needed by the connector.

    """
    if not _HAS_QUESTIONARY:
        logger.warning("questionary not installed - skipping interactive prompts.")
        return

    logger.info("")
    logger.info("=" * 70)
    logger.info("DEVELOPMENT MODE - Environment variable setup")
    logger.info("=" * 70)
    logger.info("")

    missing = [v for v in required_vars if not os.environ.get(v)]

    if not missing:
        logger.info("All required environment variables are already set.")
        return

    logger.info("Found %d missing environment variables.", len(missing))
    logger.info("")

    choice = questionary.select(
        "How would you like to proceed?",
        choices=[
            "Set variables interactively (recommended for first-time setup)",
            "Load from .env file",
            "Show list and exit (I'll set them manually)",
        ],
    ).ask()

    if choice is None:
        logger.info("Setup cancelled.")
        sys.exit(1)

    if "Show list" in choice:
        _show_missing_and_exit(missing)
    elif "Load from .env" in choice:
        _load_from_env_file(missing)
    else:
        _interactive_setup(missing)


def _show_missing_and_exit(missing: list[str]) -> None:
    """Display missing environment variables and exit.

    Prints a numbered list of missing variables with instructions for
    setting them manually.

    Args:
        missing: List of missing environment variable names.

    """
    logger.info("")
    logger.info("Missing variables:")
    for i, var in enumerate(missing, 1):
        logger.info("  %2d. %s", i, var)

    logger.info("")
    logger.info("Export them in your shell:")
    logger.info("  export VARIABLE_NAME='value'")
    logger.info("")
    logger.info("Or load a .env file:")
    logger.info("  set -a; source .env; set +a")
    sys.exit(1)


def _load_from_env_file(missing: list[str]) -> None:
    """Load missing environment variables from .env file.

    Reads a .env file from the current directory and loads missing variables
    into the environment. Exits if the file doesn't exist or variables remain missing.

    Args:
        missing: List of environment variable names to load.

    """
    env_file = Path.cwd() / ".env"

    if not env_file.exists():
        logger.error("No .env file found at: %s", env_file)
        logger.info("Create one with format:  VARIABLE_NAME=value")
        sys.exit(1)

    logger.info("Loading variables from: %s", env_file)
    logger.info("")

    loaded = 0
    for raw_line in env_file.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")

        if key in missing:
            os.environ[key] = value
            logger.info("  loaded  %s", key)
            loaded += 1

    still_missing = [v for v in missing if not os.environ.get(v)]
    _max_display = 10
    if still_missing:
        logger.warning("Still missing %d variables:", len(still_missing))
        for v in still_missing[:_max_display]:
            logger.warning("  - %s", v)
        if len(still_missing) > _max_display:
            logger.warning(
                "  … and %d more",
                len(still_missing) - _max_display,
            )
        sys.exit(1)

    logger.info("")
    logger.info("Loaded %d variables from .env file.", loaded)


def _interactive_setup(missing: list[str]) -> None:
    """Prompt user to input each missing environment variable value.

    Interactively collects values for missing variables, optionally saves them
    to a .env file for future use.

    Args:
        missing: List of environment variable names to configure.

    """
    logger.info("")
    logger.info("Enter values for each variable (press Enter to skip).")
    logger.info("")

    env_lines: list[str] = []
    set_count = 0

    for i, var in enumerate(missing, 1):
        secret_hint = _env_var_to_secret_name(var)
        value = questionary.text(
            f"[{i}/{len(missing)}] {var}:",
            instruction=f"(Secret Manager name: {secret_hint})",
        ).ask()

        if value is None:
            logger.info("Setup cancelled.")
            sys.exit(1)

        if value.strip():
            os.environ[var] = value.strip()
            env_lines.append(f"{var}={value.strip()}")
            set_count += 1

    if set_count == 0:
        logger.warning("No variables were set.")
        sys.exit(1)

    logger.info("Set %d variables in current session.", set_count)

    if env_lines:
        save = questionary.confirm(
            "Save these variables to .env file for future use?",
            default=True,
        ).ask()

        if save:
            env_file = Path.cwd() / ".env"
            with env_file.open("a") as fh:
                fh.write("\n# Added by deploy_blocks.py\n")
                fh.write("\n".join(env_lines))
                fh.write("\n")
            logger.info("Saved to: %s", env_file)

    still_missing = [v for v in missing if not os.environ.get(v)]
    if still_missing:
        logger.warning(
            "%d variables were skipped - the script may fail.",
            len(still_missing),
        )


def load_connector_module(blocks_path: str | Path) -> tuple[Path, object, object, str]:
    """Dynamically load a connector ``blocks.py`` as a Python module.

    The connector's parent directory is added to ``sys.path`` so that relative
    imports (e.g. ``from models import …``) work correctly.

    Args:
        blocks_path: Path to the connector's ``blocks.py`` file.

    Returns:
        ``(resolved_path, module, module_spec, connector_name)``

    Raises:
        FileNotFoundError: If *blocks_path* does not exist.

    """
    blocks_file = Path(blocks_path).resolve()

    if not blocks_file.is_file():
        msg = f"Blocks file not found: {blocks_file}"
        raise FileNotFoundError(msg)

    connector_name = blocks_file.parent.name
    connector_dir = str(blocks_file.parent)

    if connector_dir not in sys.path:
        sys.path.insert(0, connector_dir)

    module_name = f"{connector_name}_blocks"
    spec = importlib.util.spec_from_file_location(module_name, blocks_file)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module

    return blocks_file, module, spec, connector_name


def _validate_prefect_api_url() -> str:
    """Validate and return PREFECT_API_URL setting.

    Checks that PREFECT_API_URL is configured and accessible. Exits with
    helpful error message if not set.

    Returns:
        The configured Prefect API URL.

    """
    try:
        url = PREFECT_API_URL.value()
    except (AttributeError, ValueError):
        logger.exception(
            "Failed to read PREFECT_API_URL from Prefect settings",
        )
        logger.info(
            "Set it with prefect config set PREFECT_API_URL='https://…/api'",
        )
        sys.exit(1)

    if not url:
        logger.error("PREFECT_API_URL is not set.")
        logger.info(
            "Set it with prefect config set PREFECT_API_URL='https://…/api'",
        )
        sys.exit(1)

    return url


def _handle_block_creation_error(error: Exception, prefect_api_url: str) -> None:
    """Handle block creation errors with troubleshooting guidance.

    Logs the error with diagnostic hints for common issues and exits.

    Args:
        error: The exception that occurred.
        prefect_api_url: The Prefect API URL being used.

    """
    logger.error("Block creation failed: %s: %s", type(error).__name__, error)
    logger.info("Troubleshooting:")
    logger.info("  - Verify PREFECT_API_URL: %s", prefect_api_url)
    logger.info("  - Check server availability:  curl %s/health", prefect_api_url)
    logger.info("  - List blocks:  prefect block ls")
    sys.exit(1)


def _setup_argument_parser() -> argparse.ArgumentParser:
    """Build and configure command-line argument parser.

    Creates parser with secret manager arguments (if available) and
    connector-specific options.

    Returns:
        Configured ArgumentParser instance.

    """
    if _HAS_SECRET_MANAGER:
        parser = build_arg_parser()
    else:
        parser = argparse.ArgumentParser(
            description="Deploy Prefect blocks for a connector",
        )

    parser.add_argument(
        "--blocks-path",
        required=True,
        help=(
            "Path to the connector's blocks.py file (e.g. connectors/adjust/blocks.py)"
        ),
    )
    parser.description = (
        "Deploy Prefect blocks for a connector, loading secrets from "
        "Google Cloud Secret Manager or environment variables."
    )
    return parser


def _log_connector_info(
    args: argparse.Namespace,
    blocks_file: Path,
    connector_name: str,
    required_vars: list[str],
) -> None:
    """Log connector deployment information.

    Displays connector name, blocks file location, and count of required
    environment variables.

    Args:
        args: Parsed command-line arguments.
        blocks_file: Path to the connector's blocks.py file.
        connector_name: Name of the connector.
        required_vars: List of required environment variable names.

    """
    logger.info("")
    logger.info("=" * 70)
    logger.info("Deploying Prefect blocks from: %s", args.blocks_path)
    logger.info("=" * 70)
    logger.info("Connector:   %s", connector_name.upper())

    try:
        logger.info("Blocks file: %s", blocks_file.relative_to(Path.cwd()))
    except ValueError:
        logger.info("Blocks file: %s", blocks_file)

    logger.info("Detected %d required environment variables.", len(required_vars))
    if not required_vars:
        logger.info(
            "  (If the connector needs secrets, ensure it uses "
            "os.environ.get() or decode_secret().)",
        )


def _setup_environment_variables(
    args: argparse.Namespace,
    required_vars: list[str],
) -> None:
    """Configure environment variables for the connector.

    In development: prompts user interactively or loads from .env file.
    In production: loads secrets from Google Cloud Secret Manager.

    Args:
        args: Parsed command-line arguments.
        required_vars: List of required environment variable names.

    """
    if is_development_environment():
        logger.info("Environment: development")
        prompt_for_environment_variables(required_vars)
    else:
        logger.info("Environment: production")
        if _HAS_SECRET_MANAGER:
            initialise_secret_manager(args)
            load_secrets_into_environment(required_vars)
        else:
            logger.warning(
                "Secret Manager not available - using existing environment variables.",
            )


def _execute_blocks_module(
    module: object,
    spec: object,
    connector_name: str,
) -> None:
    """Execute the connector's blocks.py module to deploy blocks.

    Preserves logging configuration during execution and reports success.

    Args:
        module: The loaded module object.
        spec: The module spec containing the loader.
        connector_name: Name of the connector for logging.

    """
    saved_handlers = list(_root.handlers)
    saved_level = _root.level
    saved_stdout, saved_stderr = sys.stdout, sys.stderr
    sys.stdout = _UrlRewritingWriter(sys.stdout)  # type: ignore[assignment]
    sys.stderr = _UrlRewritingWriter(sys.stderr)  # type: ignore[assignment]
    try:
        spec.loader.exec_module(module)
    finally:
        sys.stdout, sys.stderr = saved_stdout, saved_stderr

    if _root.handlers != saved_handlers or _root.level != saved_level:
        _root.handlers = saved_handlers
        _root.level = saved_level

    sys.stdout.flush()
    sys.stderr.flush()

    logger.info("")
    logger.info(
        "%s connector blocks deployed successfully. Run 'prefect block ls' to verify.",
        connector_name.upper(),
    )
    logger.info("")
    logger.info("")
    sys.stdout.flush()


def main() -> None:
    """Deploy Prefect blocks.

    Orchestrates the full deployment workflow:
    1. Parse command-line arguments
    2. Load and analyze connector module
    3. Detect required environment variables
    4. Load secrets or prompt for values
    5. Execute blocks.py to register blocks with Prefect

    """
    if str(_SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(_SCRIPT_DIR))

    builtins.decode_secret = decode_secret  # type: ignore[attr-defined]

    parser = _setup_argument_parser()
    args = parser.parse_args()

    try:
        blocks_file, module, spec, connector_name = load_connector_module(
            args.blocks_path,
        )
    except FileNotFoundError:
        logger.exception("Connector module not found")
        sys.exit(1)

    required_vars = extract_env_vars_from_file(blocks_file)

    _log_connector_info(args, blocks_file, connector_name, required_vars)

    _setup_environment_variables(args, required_vars)

    prefect_api_url = _validate_prefect_api_url()
    logger.info("Prefect API: %s", prefect_api_url)
    logger.info("Executing `%s` …", args.blocks_path)
    logger.info("")
    sys.stdout.flush()

    try:
        _execute_blocks_module(module, spec, connector_name)
    except (ImportError, AttributeError, ValueError) as exc:
        _handle_block_creation_error(exc, prefect_api_url)


if __name__ == "__main__":
    main()
