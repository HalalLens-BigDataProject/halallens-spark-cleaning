package cleaning.output

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, struct, to_json}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import cleaning.config.SparkConfig

object KafkaSink {

  def write(df: DataFrame): StreamingQuery = {
    val c = SparkConfig.conf
    val trigger = Trigger.ProcessingTime(c.getString("sink.trigger-interval"))

    c.getString("sink.mode") match {

      case "console" =>
        df.writeStream
          .trigger(trigger)
          .foreachBatch { (batch: DataFrame, id: Long) =>
            if (!batch.isEmpty) {
              println(s"\n=== Batch $id: ${batch.count()} clean products (showing first 3) ===")
              batch.limit(3).toJSON.collect().foreach(println)
            }
          }
          .start()

      case "kafka" =>
        df.select(
            col("barcode").as("key"),
            to_json(struct(df.columns.map(col): _*)).as("value"))
          .writeStream
          .format("kafka")
          .option("kafka.bootstrap.servers", c.getString("kafka.bootstrap-servers"))
          .option("topic", c.getString("kafka.topic-output"))
          .option("checkpointLocation", c.getString("sink.checkpoint-dir"))
          .trigger(trigger)
          .start()

      case other =>
        throw new IllegalArgumentException(s"sink.mode must be console or kafka, got: $other")
    }
  }
}
