package cleaning

import scala.jdk.CollectionConverters._
import cleaning.config.SparkConfig
import cleaning.ingestion.KafkaSource
import cleaning.output.KafkaSink
import cleaning.processing.DataCleaner

object CleaningApp {
  def main(args: Array[String]): Unit = {
    val spark = SparkConfig.session()
    val generic = SparkConfig.conf.getStringList("cleaning.generic-tags").asScala.toSeq

    val raw   = KafkaSource.read(spark)
    val clean = DataCleaner.clean(raw, generic)
    KafkaSink.write(clean).awaitTermination()
  }
}
