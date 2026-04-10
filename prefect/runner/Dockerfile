ARG RUNNER_TAG=main

FROM docker:27-cli AS docker-cli

FROM europe-west4-docker.pkg.dev/prj-dgl-c-assets/containers/datahub-peng-dif-devops-runner:${RUNNER_TAG}

# Copy Docker CLI binary from the official image (daemon runs on the host via mounted socket)
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

# Scripts
COPY prefect/runner/deploy/entrypoint.sh                /opt/scripts/deploy.sh
COPY .azure-pipelines/scripts/run_deployments.py        /opt/scripts/run_deployments.py
COPY prefect/deploy_blocks.py                           /opt/scripts/deploy_blocks.py
COPY prefect/secret_manager.py                          /opt/scripts/secret_manager.py
COPY prefect/blocks.py                                  /opt/scripts/global_blocks.py
RUN chmod +x /opt/scripts/deploy.sh

# Bake shared workspace files into the image so the deploy entrypoint can
# populate /workspace without needing ConfigMaps.
COPY pyproject.toml          /opt/workspace/pyproject.toml
COPY uv.lock                 /opt/workspace/uv.lock
COPY prefect/get_env.py      /opt/workspace/prefect/get_env.py
COPY prefect/get_dlt_dir.py  /opt/workspace/prefect/get_dlt_dir.py
COPY prefect/alert.py        /opt/workspace/prefect/alert.py
COPY prefect/templates/      /opt/workspace/prefect/templates/