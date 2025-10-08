#!/usr/bin/env python3
"""Script to validate deployment names in prefect.yaml files.

Checks that each deployment name either:
- starts with 'test_'
- ends with '_qa'
- ends with '_prd'
"""

import argparse
import logging
import sys
from pathlib import Path

import yaml

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
)
logger = logging.getLogger(__name__)


def validate_deployment_name(name: str) -> bool:
    """Validate that a deployment name follows the naming convention.

    Checks if the name:
    - Starts with 'test_' OR
    - Ends with '_qa' OR
    - Ends with '_prd'

    Args:
        name: The deployment name to validate

    Returns:
        True if valid, False otherwise

    """
    return name.startswith("test_") or name.endswith(("_qa", "_prd", "_prod"))


def validate_prefect_yaml(yaml_file_path: str) -> list[str]:
    """Validate all deployment names in a prefect.yaml file.

    Args:
        yaml_file_path: Path to the prefect.yaml file

    Returns:
        A list of invalid deployment names

    """
    invalid_names = []

    try:
        yaml_path = Path(yaml_file_path)
        with yaml_path.open() as f:
            yaml_content = yaml.safe_load(f)

        if not yaml_content or not isinstance(yaml_content, dict):
            logger.warning(
                "Warning: %s does not contain valid YAML content",
                yaml_file_path,
            )
            return invalid_names

        deployments = yaml_content.get("deployments", [])

        if not deployments:
            logger.warning("Warning: No deployments found in %s", yaml_file_path)
            return invalid_names

        for deployment in deployments:
            name = deployment.get("name")
            if not name:
                logger.warning(
                    "Warning: Deployment without name found in %s",
                    yaml_file_path,
                )
                continue

            if not validate_deployment_name(name):
                invalid_names.append(name)

    except (yaml.YAMLError, FileNotFoundError, PermissionError):
        logger.exception("Error processing %s", yaml_file_path)

    return invalid_names


def main() -> None:
    """Validate deployment names in prefect.yaml files.

    Parses command-line arguments and checks each file for proper deployment naming.
    Exits with code 1 if any deployment names are invalid.
    """
    parser = argparse.ArgumentParser(
        description="Validate Prefect deployment naming conventions",
    )
    parser.add_argument(
        "files",
        nargs="+",
        help="List of prefect.yaml files to validate",
    )

    args = parser.parse_args()

    all_invalid_names = {}
    exit_code = 0

    for file_path in args.files:
        yaml_path = Path(file_path)
        if not yaml_path.exists():
            logger.error("Error: File %s does not exist", file_path)
            exit_code = 1
            continue

        invalid_names = validate_prefect_yaml(file_path)
        if invalid_names:
            all_invalid_names[file_path] = invalid_names
            exit_code = 1

    if all_invalid_names:
        logger.error(
            "\n❌ The following deployment names do not follow the naming convention:",
        )
        for file_path, names in all_invalid_names.items():
            logger.error("\nFile: %s", file_path)
            for name in names:
                logger.error("  - %s", name)
    else:
        logger.info("✅ All deployment names follow the naming convention!")

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
