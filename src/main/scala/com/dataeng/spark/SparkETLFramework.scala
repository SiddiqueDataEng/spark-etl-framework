package com.dataeng.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.util.Properties
import scala.util.{Try, Success, Failure}

/**
 * Spark-Based ETL Framework
 * Replaces traditional SSIS with distributed Spark pipelines
 * Version: Spark 2.4.x (2019)
 */
object SparkETLFramework {
  
  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      println("Usage: SparkETLFramework <config-file>")
      System.exit(1)
    }
    
    val configFile = args(0)
    val spark = createSparkSession()
    
    try {
      val config = loadConfig(configFile)
      val pipeline = new ETLPipeline(spark, config)
      pipeline.execute()
    } catch {
      case e: Exception =>
        println(s"Pipeline failed: ${e.getMessage}")
        e.printStackTrace()
        System.exit(1)
    } finally {
      spark.stop()
    }
  }
  
  def createSparkSession(): SparkSession = {
    SparkSession.builder()
      .appName("Spark ETL Framework")
      .config("spark.sql.shuffle.partitions", "200")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()
  }
  
  def loadConfig(configFile: String): Map[String, String] = {
    // Simplified config loading
    Map(
      "source.type" -> "jdbc",
      "source.url" -> "jdbc:sqlserver://localhost:1433;database=SourceDB",
      "target.type" -> "parquet",
      "target.path" -> "/data/warehouse"
    )
  }
}

class ETLPipeline(spark: SparkSession, config: Map[String, String]) {
  
  import spark.implicits._
  
  def execute(): Unit = {
    println("Starting ETL Pipeline...")
    
    // Extract
    val sourceData = extract()
    
    // Transform
    val transformedData = transform(sourceData)
    
    // Load
    load(transformedData)
    
    println("ETL Pipeline completed successfully")
  }
  
  def extract(): DataFrame = {
    println("Extracting data from source...")
    
    val sourceType = config.getOrElse("source.type", "jdbc")
    
    sourceType match {
      case "jdbc" => extractFromJDBC()
      case "csv" => extractFromCSV()
      case "json" => extractFromJSON()
      case "parquet" => extractFromParquet()
      case _ => throw new IllegalArgumentException(s"Unsupported source type: $sourceType")
    }
  }
  
  def extractFromJDBC(): DataFrame = {
    val url = config("source.url")
    val table = config.getOrElse("source.table", "dbo.SourceTable")
    val user = config.getOrElse("source.user", "sa")
    val password = config.getOrElse("source.password", "")
    
    val connectionProperties = new Properties()
    connectionProperties.put("user", user)
    connectionProperties.put("password", password)
    connectionProperties.put("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
    
    spark.read
      .jdbc(url, table, connectionProperties)
  }
  
  def extractFromCSV(): DataFrame = {
    val path = config("source.path")
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)
  }
  
  def extractFromJSON(): DataFrame = {
    val path = config("source.path")
    spark.read.json(path)
  }
  
  def extractFromParquet(): DataFrame = {
    val path = config("source.path")
    spark.read.parquet(path)
  }
  
  def transform(df: DataFrame): DataFrame = {
    println("Transforming data...")
    
    df
      .withColumn("load_timestamp", current_timestamp())
      .withColumn("year", year(col("order_date")))
      .withColumn("month", month(col("order_date")))
      .withColumn("day", dayofmonth(col("order_date")))
      .filter(col("status") =!= "CANCELLED")
      .dropDuplicates("order_id")
  }
  
  def load(df: DataFrame): Unit = {
    println("Loading data to target...")
    
    val targetType = config.getOrElse("target.type", "parquet")
    val targetPath = config("target.path")
    
    targetType match {
      case "parquet" => loadToParquet(df, targetPath)
      case "jdbc" => loadToJDBC(df)
      case "delta" => loadToDelta(df, targetPath)
      case _ => throw new IllegalArgumentException(s"Unsupported target type: $targetType")
    }
  }
  
  def loadToParquet(df: DataFrame, path: String): Unit = {
    df.write
      .mode("overwrite")
      .partitionBy("year", "month")
      .parquet(path)
  }
  
  def loadToJDBC(df: DataFrame): Unit = {
    val url = config("target.url")
    val table = config("target.table")
    val user = config.getOrElse("target.user", "sa")
    val password = config.getOrElse("target.password", "")
    
    val connectionProperties = new Properties()
    connectionProperties.put("user", user)
    connectionProperties.put("password", password)
    connectionProperties.put("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
    
    df.write
      .mode("append")
      .jdbc(url, table, connectionProperties)
  }
  
  def loadToDelta(df: DataFrame, path: String): Unit = {
    df.write
      .format("delta")
      .mode("overwrite")
      .partitionBy("year", "month")
      .save(path)
  }
}

/**
 * Data Quality Framework
 */
object DataQualityChecker {
  
  def validateDataFrame(df: DataFrame, rules: Seq[ValidationRule]): ValidationResult = {
    val results = rules.map(rule => rule.validate(df))
    ValidationResult(results)
  }
}

trait ValidationRule {
  def validate(df: DataFrame): RuleResult
}

case class NotNullRule(columnName: String) extends ValidationRule {
  def validate(df: DataFrame): RuleResult = {
    val nullCount = df.filter(col(columnName).isNull).count()
    RuleResult(s"NotNull($columnName)", nullCount == 0, s"Found $nullCount null values")
  }
}

case class UniqueRule(columnName: String) extends ValidationRule {
  def validate(df: DataFrame): RuleResult = {
    val totalCount = df.count()
    val distinctCount = df.select(columnName).distinct().count()
    RuleResult(s"Unique($columnName)", totalCount == distinctCount, 
      s"Found ${totalCount - distinctCount} duplicates")
  }
}

case class RuleResult(ruleName: String, passed: Boolean, message: String)
case class ValidationResult(results: Seq[RuleResult]) {
  def isValid: Boolean = results.forall(_.passed)
}
