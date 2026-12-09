package cleaning.config

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.SparkSession

object SparkConfig {

  val conf: Config = ConfigFactory.load()

  def session(): SparkSession = {
    val spark = SparkSession.builder()
      .appName("halallens-spark-cleaning")
      .master(conf.getString("spark.master"))
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.jsonGenerator.ignoreNullFields", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
