#!/usr/bin/env python

"""Generate environment identifier based on execution environment and git commit."""

import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import git
import toml


def get_short_git_hash(length: int = 3) -> str:
    """Get short git hash of the current commit.

    Args:
        length: The number of characters to use for the short hash. Default: 3

    Returns:
        Short git hash string

    """
    try:
        repo_path = Path.cwd()
        repo = git.Repo(repo_path)
        return repo.git.rev_parse("HEAD", short=length)
    except (git.GitCommandError, git.InvalidGitRepositoryError):
        return "unknown"


def get_version_from_pyproject(
    pyproject_path: Path = Path(__file__).parent.parent / "pyproject.toml",
) -> str:
    """Get project version from pyproject.toml.

    Args:
        pyproject_path: Path to the pyproject.toml file.
            Default is the repository root pyproject.toml.

    Returns:
        Project version string

    """
    try:
        if pyproject_path.exists():
            pyproject_data = toml.load(pyproject_path)
            return pyproject_data.get("project", {}).get("version", "unknown")

    except (toml.TomlDecodeError, FileNotFoundError, PermissionError):
        pass

    return "unknown"


def generate_env_identifier() -> str:
    """Generate environment identifier based on execution environment.

    Returns:
        Environment identifier string

    """
    execution_env = os.environ.get("EXECUTION_ENV", "")
    today = datetime.now(tz=UTC).strftime("%y%m%d")
    git_hash = get_short_git_hash()

    if execution_env.upper() == "PROD":
        return get_version_from_pyproject()

    if execution_env.upper() == "QA":
        return f"{execution_env}-{today}-{git_hash}"

    return f"dev-{today}-{git_hash}"


def main() -> None:
    """Print environment identifier to stdout."""
    identifier = generate_env_identifier()
    sys.stdout.write(f"{identifier}")


if __name__ == "__main__":
    main()
