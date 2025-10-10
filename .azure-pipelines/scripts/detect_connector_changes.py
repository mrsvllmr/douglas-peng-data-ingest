#!/usr/bin/env python

"""Detect changes in prefect/connectors and generate a matrix for CI pipeline."""

import argparse
import json
import logging
import sys
from pathlib import Path

import git

logger = logging.getLogger(__name__)


def get_changed_files(base_branch: str = "origin/main") -> list[str]:
    """Get a list of files changed between HEAD and the base branch.

    Args:
        base_branch: The base branch to compare against.
            - `origin/main` to compare the current branch with the main branch
                (useful in PRs)
            - `HEAD^` to compare with the previous commit
                (useful in CI after merge)
            - Default: `origin/main`

    Returns:
        List of changed file paths

    """
    try:
        repo_path = Path.cwd()
        repo = git.Repo(repo_path)
        logger.info("Getting changed files between HEAD and %s", base_branch)

        diff_index = repo.git.diff(f"{base_branch}...HEAD", name_only=True)

        files = [file for file in diff_index.split("\n") if file.strip()]
        logger.info("Found %d changed files", len(files))
    except git.GitCommandError as e:
        logger.exception("Error executing git command", exc_info=e)
        return []
    except git.InvalidGitRepositoryError as e:
        logger.exception("Current directory is not a valid git repository", exc_info=e)
        return []
    else:
        return files


def filter_connector_changes(changed_files: list[str]) -> dict[str, list[str]]:
    """Filter changes to only include files in prefect/connectors subdirectories.

    Args:
        changed_files: List of changed file paths

    Returns:
        Dictionary mapping connector names to lists of changed files

    """
    connector_changes: dict[str, list[str]] = {}
    connector_base_path = "prefect/connectors/"

    logger.info("Filtering for changes in %s", connector_base_path)

    for file in changed_files:
        if file.startswith(connector_base_path):
            # Extract the connector name (first directory after prefect/connectors/)
            parts = file[len(connector_base_path) :].split("/")
            if parts and parts[0]:  # Make sure we have a valid connector name
                connector_name = parts[0]
                if connector_name not in connector_changes:
                    connector_changes[connector_name] = []
                    logger.info("Found changes in connector: %s", connector_name)
                connector_changes[connector_name].append(file)

    # Filter out connectors that have been completely deleted
    connectors_to_remove = []
    for connector_name in connector_changes:
        connector_path = Path(connector_base_path) / connector_name
        if not connector_path.exists():
            logger.info(
                "Connector '%s' has been deleted, excluding from matrix",
                connector_name,
            )
            connectors_to_remove.append(connector_name)

    for connector_name in connectors_to_remove:
        del connector_changes[connector_name]

    logger.info(
        "Found changes in %d connectors (after filtering deleted)",
        len(connector_changes),
    )
    return connector_changes


def build_matrix(connector_changes: dict[str, list[str]]) -> dict:
    """Build a matrix dictionary for the CI pipeline.

    Args:
        connector_changes: Dictionary with connector names and their changed files

    Returns:
        Matrix dictionary for CI pipeline

    """
    matrix = {}

    for connector_name in connector_changes:
        matrix[connector_name] = {
            "prefect_file": "prefect.yaml",
            "connector_name": connector_name,
        }
        logger.info("Adding matrix entry for connector: %s", connector_name)

    return matrix


def main() -> dict:
    """Detect changes and build a matrix for CI pipeline.

    Returns:
        Matrix dictionary for CI pipeline

    """
    # Set up logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Parse command-line arguments
    parser = argparse.ArgumentParser(
        description="Detect connector changes for CI pipeline",
    )
    parser.add_argument(
        "--base-branch",
        default="origin/main",
        help="Base branch to compare against (e.g., 'origin/main' or 'HEAD^')",
    )
    args = parser.parse_args()

    logger.info("Starting detection of connector changes")

    # Get changed files between HEAD and the base branch
    changed_files = get_changed_files(args.base_branch)

    # Filter for changes in prefect/connectors subdirectories
    connector_changes = filter_connector_changes(changed_files)

    # Build the matrix dictionary
    matrix = build_matrix(connector_changes)

    # Output the matrix as JSON to stdout for CI pipeline consumption
    sys.stdout.write(json.dumps(matrix, indent=2) + "\n")

    # Return the matrix as well (useful if this script is imported)
    return matrix


if __name__ == "__main__":
    main()
