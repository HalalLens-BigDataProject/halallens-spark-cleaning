package cleaning.ingestion

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json}
import cleaning.config.SparkConfig
import cleaning.processing.Schemas

object KafkaSource {

  def read(spark: SparkSession): DataFrame = {
    val c = SparkConfig.conf

    c.getString("source.mode") match {

      case "file" =>
        spark.readStream
          .schema(Schemas.raw)
          .option("maxFilesPerTrigger", c.getInt("source.max-files-per-trigger"))
          .json(c.getString("source.file-dir"))

      case "kafka" =>
        spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", c.getString("kafka.bootstrap-servers"))
          .option("subscribe", c.getString("kafka.topic-input"))
          .option("startingOffsets", c.getString("kafka.starting-offsets"))
          .load()
          .select(from_json(col("value").cast("string"), Schemas.raw).as("r"))
          .select("r.*")

      case other =>
        throw new IllegalArgumentException(s"source.mode must be file or kafka, got: $other")
    }
  }
}
