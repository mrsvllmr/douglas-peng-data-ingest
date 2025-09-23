# data load tool (`dlt`)

## Persisting pipeline artifacts on the Prefect VM disk when running in Docker

The script `prefect/get-dlt-dir.py` executed during a Prefect deployment determines the correct host directory (OS aware) to map to `/var/dlt` in the container, ensuring artifacts are saved outside the container and survive restarts in the user’s home directory under `~/.dlt/docker`. The script output is used as the Docker `-v` volume mapping.