FROM prefecthq/prefect:3.3.7-python3.11
RUN apt-get update

ARG CONNECTOR_NAME
ARG DEPENDENCY_GROUP

# Copy repo contents
COPY . /opt/prefect/$CONNECTOR_NAME/
WORKDIR /opt/prefect/$CONNECTOR_NAME/

# This approximately follows this guide: https://hynek.me/articles/docker-uv/
# Which creates a standalone environment with the dependencies.

# - Silence uv complaining about not being able to use hard links,
# - tell uv to byte-compile packages for faster application startups,
# - prevent uv from accidentally downloading isolated Python builds,
# - pick a Python (use `/usr/bin/python3.12` on uv 0.5.0 and later),
# - and finally declare `/opt/prefect/Dbt` as the target for `uv sync`.
ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/prefect/$CONNECTOR_NAME/.venv

COPY --from=ghcr.io/astral-sh/uv:0.6.3 /uv /uvx /bin/

# Synchronize dependencies.
# This layer is cached until uv.lock or pyproject.toml change.
RUN uv sync \
    --frozen \
    --no-group dev \
    --group $DEPENDENCY_GROUP

ENV PATH="/opt/prefect/$CONNECTOR_NAME/.venv/bin:$PATH"