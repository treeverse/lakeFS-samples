FROM jupyter/minimal-notebook:notebook-7.0.6 AS base

# lakefs                 - high-level Python client used for repositories, branches and commits
# lakefs-enterprise-sdk  - adds the Datasets API; pinned to match treeverse/lakefs-enterprise
# boto3                  - used only to show the objects landing in Backblaze B2 directly
RUN pip install --no-cache-dir \
    lakefs==0.16.0 \
    lakefs-enterprise-sdk==1.100.0 \
    boto3==1.35.36 \
    pandas==2.2.3

# Disable the "Would you like to receive official Jupyter news?" popup
RUN jupyter labextension disable "@jupyterlab/apputils-extension:announcements"

# Optional: FUSE support for lakeFS Mount (Everest) inside this container.
# Built only by docker-compose.mount.yml; the Everest binary itself is mounted
# from outside the repository at run time.
FROM base AS with-mount
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends fuse3 \
    && rm -rf /var/lib/apt/lists/*
USER ${NB_UID}

# The default image, used by both notebooks.
FROM base AS default
