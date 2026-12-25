# Big Data Processing Labs

Lab assignments for the Big Data Processing course at TU Delft.

## Assignments

| # | Topic | Description |
|---|-------|-------------|
| 1 | Functional Programming | Functional programming in Scala: functions and lambdas, pattern matching, the Scala API, and processing small real-life datasets. |
| 2 | Unix | Working in the terminal: Bash basics, building pipelines for data manipulation, and writing scripts to automate tasks. |
| 3 | Spark | Processing data with Apache Spark in Scala, using RDDs, DataFrames and Spark SQL. |
| 4 | Flink | Stream processing of GitHub commit data with Apache Flink, covering state, windows, joins and complex event processing (CEP). |

## Data files

The datasets are stored compressed (`.gz`). Unzip them before running the Spark or Flink code, from the repo root:

```bash
gunzip -k flink/data/*.json.gz spark/data/*.json.gz
```

On Windows, you can extract them with [7-Zip](https://www.7-zip.org/) into the same folder.

## Contributors

- Oleh Dzoba
- [Petar Iliev](https://github.com/PSpinosaurus)