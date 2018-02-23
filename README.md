# Spark-Based ETL Framework

## Overview
Production-ready ETL framework replacing traditional SSIS with distributed Spark pipelines. Supports batch processing, data quality validation, and multiple data sources/targets.

## Technologies 
- Apache Spark 3.5+.7
- Scala 2.12++++.12
- Python 3.9+
- Delta Lake 0.6.1
- SQL Server JDBC Driver

## Features
- Multi-source data extraction (JDBC, CSV, JSON, Parquet)
- Configurable transformations
- Data quality framework
- Partition management
- Delta Lake support
- Error handling and logging
- Performance optimization

## Project Structure
```
├── src/
│   ├── main/
│   │   ├── scala/          # Scala implementation
│   │   └── python/         # PySpark implementation
├── config/                 # Configuration files
├── scripts/               # Deployment scripts
└── docs/                  # Documentation
```

## Quick Start

### Build Scala Version
```bash
sbt clean assembly
```

### Run Spark Job
```bash
spark-submit \
  --class com.dataeng.spark.SparkETLFramework \
  --master yarn \
  --deploy-mode cluster \
  --num-executors 10 \
  --executor-cores 4 \
  --executor-memory 8G \
  --driver-memory 4G \
  target/scala-2.11/spark-etl-framework-assembly-1.0.jar \
  config/pipeline-config.json
```

### Run PySpark Version
```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --num-executors 10 \
  --executor-cores 4 \
  --executor-memory 8G \
  src/main/python/pyspark_etl.py
```

## Configuration

Example pipeline configuration:
```json
{
  "source_type": "jdbc",
  "source_url": "jdbc:sqlserver://server:1433;database=SourceDB",
  "source_table": "dbo.Sales",
  "target_type": "parquet",
  "target_path": "/data/warehouse/sales",
  "partition_cols": ["year", "month"]
}
```

## Performance Tuning
- Adjust shuffle partitions based on data size
- Use appropriate partition columns
- Enable adaptive query execution
- Configure executor memory and cores
- Use broadcast joins for small tables
