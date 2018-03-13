#!/bin/bash

# Spark ETL Job Submission Script
# Usage: ./submit-job.sh <environment> <config-file>

set -e

ENVIRONMENT=${1:-dev}
CONFIG_FILE=${2:-config/pipeline-config.json}

# Environment-specific settings
case $ENVIRONMENT in
  dev)
    MASTER="local[*]"
    NUM_EXECUTORS=2
    EXECUTOR_CORES=2
    EXECUTOR_MEMORY="2G"
    DRIVER_MEMORY="1G"
    ;;
  test)
    MASTER="yarn"
    NUM_EXECUTORS=5
    EXECUTOR_CORES=4
    EXECUTOR_MEMORY="4G"
    DRIVER_MEMORY="2G"
    ;;
  prod)
    MASTER="yarn"
    NUM_EXECUTORS=20
    EXECUTOR_CORES=4
    EXECUTOR_MEMORY="8G"
    DRIVER_MEMORY="4G"
    ;;
  *)
    echo "Unknown environment: $ENVIRONMENT"
    exit 1
    ;;
esac

echo "Submitting Spark ETL job to $ENVIRONMENT environment..."

spark-submit \
  --class com.dataeng.spark.SparkETLFramework \
  --master $MASTER \
  --deploy-mode cluster \
  --num-executors $NUM_EXECUTORS \
  --executor-cores $EXECUTOR_CORES \
  --executor-memory $EXECUTOR_MEMORY \
  --driver-memory $DRIVER_MEMORY \
  --conf spark.sql.shuffle.partitions=200 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=2 \
  --conf spark.dynamicAllocation.maxExecutors=50 \
  --jars lib/mssql-jdbc-7.4.1.jre8.jar,lib/delta-core_2.11-0.6.1.jar \
  target/scala-2.11/spark-etl-framework-assembly-1.0.jar \
  $CONFIG_FILE

echo "Job submitted successfully"
