# Multimodal Data Demo - Run Locally

Start by ⭐️ starring [lakeFS Community](https://go.lakefs.io/oreilly-course) project.

This repository includes multiple Jupyter Notebook which you can run on your local machine. The notebook demonstrates ML Data Version Control and Reproducibility of Multimodal Data including structured, unstructured and vector database.

In the ever-evolving landscape of machine learning (ML), data stands as the cornerstone upon which triumphant models are built. However, as ML projects expand and encompass larger and different types of datasets, the challenge of efficiently managing and controlling multimodal data at scale becomes more pronounced.

* Breaking Down Conventional Approaches:
1. The Copy/Paste Predicament: In the world of data science, it's commonplace for data scientists to extract subsets of data to their local environments for model training. This method allows for iterative experimentation, but it introduces challenges that hinder the seamless evolution of ML projects.
2. Reproducibility Constraints: Traditional practices of copying and modifying data locally lack the version control and audit-ability crucial for reproducibility. Iterating on models with various data subsets becomes a daunting task.
3. Inefficient Data Transfer: Regularly shuttling data between the central repository and local environments strains resources and time, especially when choosing different subsets of data for each training run.

* In this demo, we will demonstrate:
1. How to use lakeFS to version control your data when working with your data locally.
3. We will be leveraging the technology stack of: MinIO, Iceberg, PyTorch, MLflow and OpenAI (optional)


## Prerequisites
* Docker installed on your local machine

## Setup

1. Start by cloning this repository:

   ```bash
   git clone https://github.com/treeverse/lakeFS-samples
   cd lakeFS-samples/01_standalone_examples/multimodal-data-demo-local
   ```

2. [Contact Sales](https://lakefs.io/contact-sales/) to get the license file for lakeFS Enterprise. The Metadata Search example needs a license that includes the Metadata Search and Iceberg catalog capabilities.

3. Copy the lakeFS license file to "lakeFS-samples/01_standalone_examples/multimodal-data-demo-local" folder, then change lakeFS license file name and installation ID in the following command and run the command to provision the full stack which includes lakeFS Enterprise, MinIO, Python, Spark, Jupyter Notebook, JDK, Hadoop binaries and lakeFS Python client

   ```bash
   LAKEFS_LICENSE_FILE_NAME=license-org-name-installation-id.token LAKEFS_INSTALLATION_ID=installation-id docker compose up
   ```
   If any of the port numbers (8893, 4043, 5002, 8003, 8004, 8080, 9002 and 9003) are already in use then change the port numbers in docker-compose.yml file to any available ports.
4. Open JupyterLab UI [http://127.0.0.1:8893/](http://127.0.0.1:8893/) in your web browser.

### Environment Details

* **Jupyter Notebook** is based on the [Jupyter PySpark notebook](https://hub.docker.com/r/jupyter/pyspark-notebook/) and provides an interactive environment in which to explore lakeFS using Python, PySpark and MLflow. 
* **lakeFS Enterprise** is provisioned as part of this environment, along with the lakeFS **Metadata Search** sync (`lakefs-mds`) and query engine (`lakefs-iqs`). Metadata Search is turned on for the `main` and `LOCAL-experiment-*` branches of the `multimodal-data-local-repo` repository; change this in the lakeFS Web UI under the repository's **Settings**, then **Metadata Search**.
* **MinIO** is provided as an S3-compatible object store. You can use other S3-compatible object stores including S3, GCS, as well as Azure Blob Storage.

#### URLs and login details

* Jupyter http://localhost:8893/
* lakeFS http://localhost:8003/ (`AKIAIOSFOLKFSSAMPLES` / `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`)
* MinIO http://localhost:9003/ (`minioadmin`/`minioadmin`)
* MLflow UI http://localhost:5002/
* Spark UI http://localhost:4043/

## Demo Instructions

1. Once you have successfully completed setup then open "Image Segmentation Iceberg" notebook from JupyterLab UI and follow the instructions.
2. If you would like to try Metadata Search example: complete "Image Segmentation Iceberg" notebook first then open "metadata-search" notebook from JupyterLab UI and **use "Python (Metadata Search Kernel)" to run the notebook**.
   You can also search from the lakeFS Web UI: open the `multimodal-data-local-repo` repository, go to the **Metadata Search** tab and run SQL such as:
   ```sql
   SELECT path, size_bytes, user_metadata
   FROM "system.metadata.multimodal-data-local-repo.main".objects
   WHERE user_metadata['source.database'] = 'Airbus Ship Detection Challenge';
   ```
   The sync runs every minute, so a new commit can take a minute or two to show up in the results.
3. If you would like to try OpenAI and vector database example: complete "Image Segmentation Iceberg" notebook first then open "LLM OpenAI LangChain Demo" notebook from JupyterLab UI and follow the instructions.
4. Once you've finished, run the following to remove all the containers: 
  ```bash
   docker compose down
  ```
  ##### **Persisted data**
  Data for Postgres and MinIO is persisted in the **lakefs-enterprise-samples-data** folder, so your repositories, users and policies are still there after `docker compose down` (or `docker compose down -v`) and `docker compose up`.
  Because of this, sample notebooks that create users, groups, policies or repositories fail with `409` (already exists) errors if you run them a second time. To start from a clean environment, remove the containers and delete the folder:
  ```bash
   docker compose down
   rm -rf lakefs-enterprise-samples-data
  ```
  On Linux, Docker creates this folder as root and the Postgres data is owned by the container's `postgres` user, so use `sudo rm -rf lakefs-enterprise-samples-data` instead.

## Troubleshooting

#### Metadata Search stops syncing with `Unauthorized` errors after your machine sleeps

If your computer sleeps while the containers are running, the Metadata Search sync (`lakefs-mds`) can keep using an expired login token. New commits then stop appearing in Metadata Search results, and the `lakefs-mds` logs show errors like this every minute:

```
level=error msg="Error processing branch" ... creating namespace [multimodal-data-local-repo-metadata main system]: Unauthorized: unauthorized
```

Check the logs with `docker compose logs lakefs-mds`. To fix it, restart the sync so it signs a new token:

```bash
docker compose restart lakefs-mds
```

Within a minute, the sync catches up on every commit it missed; the logs show `Sync cycle complete` with `failures=0`.


