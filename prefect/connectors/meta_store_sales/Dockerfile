# Stage 1: Builder stage for dependencies
FROM python:3.11-slim AS builder

ARG CONNECTOR_NAME
ARG DEPENDENCY_GROUP
ARG UV_INDEX_DOUGLAS_ADO_USERNAME
ARG UV_INDEX_DOUGLAS_ADO_PASSWORD

# Copy only necessary files for dependency installation
COPY pyproject.toml .
COPY uv.lock* ./

# Set up UV environment
COPY --from=ghcr.io/astral-sh/uv:0.11.7 /uv /uvx /bin/

ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/.venv \
    UV_INDEX_DOUGLAS_ADO_USERNAME="${UV_INDEX_DOUGLAS_ADO_USERNAME}" \
    UV_INDEX_DOUGLAS_ADO_PASSWORD="${UV_INDEX_DOUGLAS_ADO_PASSWORD}"

# Create a virtual environment and install dependencies
WORKDIR /opt
RUN uv sync \
    --frozen \
    --no-group dev \
    --group $DEPENDENCY_GROUP

# Stage 2: Final runtime stage
FROM python:3.11-slim

ARG CONNECTOR_NAME

# Copy the virtual environment from the builder stage
COPY --from=builder /opt/.venv /opt/.venv

# Create directory structure and copy application code
WORKDIR /opt
RUN mkdir -p prefect/connectors/$CONNECTOR_NAME
COPY ./prefect/connectors/$CONNECTOR_NAME/ ./prefect/connectors/$CONNECTOR_NAME/
# Copy shared alert module and templates into connector directory for bare import
COPY ./prefect/alert.py ./prefect/connectors/$CONNECTOR_NAME/alert.py
COPY ./prefect/templates/ ./prefect/connectors/$CONNECTOR_NAME/templates/

# Set the virtual environment path
ENV PATH="/opt/.venv/bin:$PATH"
