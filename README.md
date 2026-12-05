# spark-workloads-data-products
Your Spark code works, but it runs on a cluster you provision, tune, and pay for whether or not a job is running, and moving it to Snowflake looks like a rewrite. In this quickstart you will migrate a PySpark analytics pipeline for a fictional wealth management firm, Tasty Bytes Consulting.

This repository holds the **Turn your Apache Spark Workloads into AI-Ready Data Products** quickstart and every file it uses, in the same layout as its [Snowflake Guides](https://github.com/Snowflake-Labs/sfquickstarts) folder.

## Contents

| Path | What it is |
|------|------------|
| [`turn-your-apache-spark-workloads-into-ai-ready-data-products.md`](turn-your-apache-spark-workloads-into-ai-ready-data-products.md) | The quickstart guide |
| [`lab-files/`](lab-files/) | Everything the lab uses, in the folder layout the guide refers to |
| [`assets/`](assets/) | The guide's assets: `lab-files.zip` (the `lab-files/` folder), plus copies of the most-used files |

## Lab files

| Path | Purpose |
|------|---------|
| `lab-files/setup.sql` | Creates the warehouse, database, schema, and stage |
| `lab-files/data/` | 50 synthetic accounts and 300 synthetic transactions |
| `lab-files/source_code/` | The PySpark workload to migrate: an orchestrator notebook and three jobs (`ingest`, `transform`, `analyze`) |
| `lab-files/migrated_code/` | The migrated code, with the `code_bundle.yml` and `requirements-bundle.txt` the Snowflake CoCo `spark-migration` skill generates for it |
| `lab-files/pipeline/` | The Pipeline Builder project (a DCM project folder: `manifest.yml` and `sources/definitions/pipeline.yml`) that orchestrates the three jobs as a task graph |
| `lab-files/00_orchestrator_snowflake.ipynb` | The Snowflake version of the orchestrator |
| `lab-files/turn-your-apache-spark-workloads-into-ai-ready-data-products.ipynb` | One notebook that runs every Snowflake step of the guide, without Snowflake CoCo |

## Get started

```bash
git clone https://github.com/sfc-gh-bcarver/spark-workloads-data-products.git
cd spark-workloads-data-products/lab-files
```

Then follow the guide from **Set Up Snowflake**. The data and the company in this lab are synthetic.

## License

Apache License 2.0. See [LICENSE](LICENSE).
