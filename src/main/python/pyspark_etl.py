"""
PySpark ETL Framework
Production-ready ETL framework using PySpark 2.4.x
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
import logging
import sys

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SparkETLFramework:
    """Main ETL Framework class"""
    
    def __init__(self, app_name="Spark ETL Framework"):
        self.spark = self._create_spark_session(app_name)
        
    def _create_spark_session(self, app_name):
        """Create and configure Spark session"""
        return SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.shuffle.partitions", "200") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
            .getOrCreate()
    
    def extract_from_jdbc(self, url, table, properties):
        """Extract data from JDBC source"""
        logger.info(f"Extracting data from JDBC: {table}")
        return self.spark.read.jdbc(url, table, properties=properties)
    
    def extract_from_csv(self, path, **options):
        """Extract data from CSV files"""
        logger.info(f"Extracting data from CSV: {path}")
        return self.spark.read.csv(path, header=True, inferSchema=True, **options)
    
    def extract_from_parquet(self, path):
        """Extract data from Parquet files"""
        logger.info(f"Extracting data from Parquet: {path}")
        return self.spark.read.parquet(path)
    
    def extract_from_json(self, path):
        """Extract data from JSON files"""
        logger.info(f"Extracting data from JSON: {path}")
        return self.spark.read.json(path)
    
    def transform_sales_data(self, df):
        """Transform sales data with business logic"""
        logger.info("Transforming sales data")
        
        return df \
            .withColumn("load_timestamp", current_timestamp()) \
            .withColumn("year", year(col("order_date"))) \
            .withColumn("month", month(col("order_date"))) \
            .withColumn("day", dayofmonth(col("order_date"))) \
            .withColumn("revenue", col("quantity") * col("unit_price")) \
            .withColumn("discount_amount", col("revenue") * col("discount_pct")) \
            .withColumn("net_revenue", col("revenue") - col("discount_amount")) \
            .filter(col("status") != "CANCELLED") \
            .dropDuplicates(["order_id", "line_item_id"])
    
    def apply_data_quality_checks(self, df, checks):
        """Apply data quality validation rules"""
        logger.info("Applying data quality checks")
        
        results = []
        for check in checks:
            result = check.validate(df)
            results.append(result)
            if not result['passed']:
                logger.warning(f"Quality check failed: {result['message']}")
        
        return results
    
    def load_to_parquet(self, df, path, partition_cols=None, mode="overwrite"):
        """Load data to Parquet format"""
        logger.info(f"Loading data to Parquet: {path}")
        
        writer = df.write.mode(mode)
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.parquet(path)
    
    def load_to_jdbc(self, df, url, table, properties, mode="append"):
        """Load data to JDBC target"""
        logger.info(f"Loading data to JDBC: {table}")
        df.write.jdbc(url, table, mode=mode, properties=properties)
    
    def load_to_delta(self, df, path, partition_cols=None, mode="overwrite"):
        """Load data to Delta Lake format"""
        logger.info(f"Loading data to Delta: {path}")
        
        writer = df.write.format("delta").mode(mode)
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.save(path)
    
    def execute_pipeline(self, config):
        """Execute complete ETL pipeline"""
        logger.info("Starting ETL pipeline execution")
        
        try:
            # Extract
            source_type = config.get('source_type')
            if source_type == 'jdbc':
                df = self.extract_from_jdbc(
                    config['source_url'],
                    config['source_table'],
                    config['source_properties']
                )
            elif source_type == 'csv':
                df = self.extract_from_csv(config['source_path'])
            elif source_type == 'parquet':
                df = self.extract_from_parquet(config['source_path'])
            else:
                raise ValueError(f"Unsupported source type: {source_type}")
            
            logger.info(f"Extracted {df.count()} records")
            
            # Transform
            df_transformed = self.transform_sales_data(df)
            logger.info(f"Transformed to {df_transformed.count()} records")
            
            # Data Quality
            if 'quality_checks' in config:
                self.apply_data_quality_checks(df_transformed, config['quality_checks'])
            
            # Load
            target_type = config.get('target_type')
            if target_type == 'parquet':
                self.load_to_parquet(
                    df_transformed,
                    config['target_path'],
                    config.get('partition_cols')
                )
            elif target_type == 'jdbc':
                self.load_to_jdbc(
                    df_transformed,
                    config['target_url'],
                    config['target_table'],
                    config['target_properties']
                )
            elif target_type == 'delta':
                self.load_to_delta(
                    df_transformed,
                    config['target_path'],
                    config.get('partition_cols')
                )
            
            logger.info("ETL pipeline completed successfully")
            return True
            
        except Exception as e:
            logger.error(f"Pipeline failed: {str(e)}")
            raise
    
    def stop(self):
        """Stop Spark session"""
        self.spark.stop()


class DataQualityCheck:
    """Base class for data quality checks"""
    
    def validate(self, df):
        raise NotImplementedError


class NotNullCheck(DataQualityCheck):
    """Check for null values in specified columns"""
    
    def __init__(self, columns):
        self.columns = columns if isinstance(columns, list) else [columns]
    
    def validate(self, df):
        for col_name in self.columns:
            null_count = df.filter(col(col_name).isNull()).count()
            if null_count > 0:
                return {
                    'passed': False,
                    'message': f"Column {col_name} has {null_count} null values"
                }
        return {'passed': True, 'message': 'No null values found'}


class UniqueCheck(DataQualityCheck):
    """Check for duplicate values in specified columns"""
    
    def __init__(self, columns):
        self.columns = columns if isinstance(columns, list) else [columns]
    
    def validate(self, df):
        total_count = df.count()
        distinct_count = df.select(*self.columns).distinct().count()
        
        if total_count != distinct_count:
            return {
                'passed': False,
                'message': f"Found {total_count - distinct_count} duplicate records"
            }
        return {'passed': True, 'message': 'All records are unique'}


class RangeCheck(DataQualityCheck):
    """Check if values are within specified range"""
    
    def __init__(self, column, min_val, max_val):
        self.column = column
        self.min_val = min_val
        self.max_val = max_val
    
    def validate(self, df):
        out_of_range = df.filter(
            (col(self.column) < self.min_val) | (col(self.column) > self.max_val)
        ).count()
        
        if out_of_range > 0:
            return {
                'passed': False,
                'message': f"{out_of_range} values out of range [{self.min_val}, {self.max_val}]"
            }
        return {'passed': True, 'message': 'All values within range'}


def main():
    """Main execution function"""
    
    # Example configuration
    config = {
        'source_type': 'csv',
        'source_path': '/data/input/sales/*.csv',
        'target_type': 'parquet',
        'target_path': '/data/output/sales',
        'partition_cols': ['year', 'month'],
        'quality_checks': [
            NotNullCheck(['order_id', 'customer_id']),
            UniqueCheck(['order_id', 'line_item_id']),
            RangeCheck('quantity', 1, 10000)
        ]
    }
    
    # Execute pipeline
    etl = SparkETLFramework()
    try:
        etl.execute_pipeline(config)
    finally:
        etl.stop()


if __name__ == "__main__":
    main()
