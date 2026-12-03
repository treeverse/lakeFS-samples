FROM jupyter/minimal-notebook:notebook-7.0.6

# lakefs-enterprise-sdk  - lakeFS API (repositories, RBAC, branch protection, pull requests);
#                          pinned to match treeverse/lakefs-enterprise
# pyiceberg              - reads the lakeFS audit log, which lakeFS stores as an Iceberg table
# anthropic              - optional: lets Claude plan the agent's task when ANTHROPIC_API_KEY is set
RUN pip install --no-cache-dir \
    lakefs-enterprise-sdk==1.113.0 \
    "pyiceberg[pyarrow,s3fs]==0.12.0" \
    anthropic==2.16.0 \
    pandas==2.2.3

# Disable the "Would you like to receive official Jupyter news?" popup
RUN jupyter labextension disable "@jupyterlab/apputils-extension:announcements"
