#!/usr/bin/env python

"""List all prefect.yaml files and generate a matrix for CI pipeline."""

import json
import logging
import sys
from pathlib import Path

logger = logging.getLogger(__name__)


def find_prefect_yaml_files() -> list[str]:
    """Find all prefect.yaml files in prefect/connectors subdirectories.

    Returns:
        List of prefect.yaml file paths relative to the repo root

    """
    try:
        repo_path = Path.cwd()
        connector_base_path = repo_path / "prefect" / "connectors"

        prefect_files = connector_base_path.glob("*/prefect.yaml")

        relative_paths = [str(p.relative_to(repo_path)) for p in prefect_files]

        logger.info("Found %d prefect.yaml files", len(relative_paths))
    except Exception as e:
        logger.exception("Error finding prefect.yaml files", exc_info=e)
        return []
    else:
        return relative_paths


def extract_connector_name(file_path: str) -> str:
    """Extract connector name from file path.

    Args:
        file_path: Path to prefect.yaml file

    Returns:
        Connector name

    """
    connector_name_index = 2

    parts = file_path.split("/")
    # The connector name is the directory after prefect/connectors/
    return parts[connector_name_index] if len(parts) > connector_name_index else ""


def build_matrix(prefect_files: list[str]) -> dict:
    """Build a matrix dictionary for the CI pipeline.

    Args:
        prefect_files: List of prefect.yaml file paths

    Returns:
        Matrix dictionary for CI pipeline

    """
    matrix = {}

    for file_path in prefect_files:
        connector_name = extract_connector_name(file_path)
        if connector_name:
            matrix[connector_name] = {
                "prefect_file": "prefect.yaml",
                "connector_name": connector_name,
            }
            logger.info("Adding matrix entry for connector: %s", connector_name)

    return matrix


def main() -> dict:
    """Find all prefect.yaml files and build a matrix for CI pipeline.

    Returns:
        Matrix dictionary for CI pipeline

    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    logger.info("Starting discovery of prefect.yaml files")

    prefect_files = find_prefect_yaml_files()
    matrix = build_matrix(prefect_files)

    # Output the matrix as JSON to stdout for CI pipeline consumption
    sys.stdout.write(json.dumps(matrix, indent=2) + "\n")

    return matrix


if __name__ == "__main__":
    main()
