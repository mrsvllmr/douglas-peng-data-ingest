"""Determine and print the dlt directory mapping."""

import os
from pathlib import Path

host_dir = ".dlt/docker"
container_dir = "var/dlt"

if os.environ.get("EXECUTION_ENV"):
    user = "prefectuser"
    print(f"/home/{user}/{host_dir}:/{container_dir}")  # noqa: T201
else:
    home_dir = Path("~").expanduser()
    volume_mapping = f"{home_dir}/{host_dir}:/{container_dir}"
    print(volume_mapping)  # noqa: T201
