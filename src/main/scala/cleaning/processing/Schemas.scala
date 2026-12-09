package cleaning.processing

import org.apache.spark.sql.types._

object Schemas {
  val raw: StructType = new StructType()
    .add("code", StringType)                       // string: barcodes start with zeros
    .add("product_name", StringType)
    .add("brands", StringType)
    .add("countries_tags", ArrayType(StringType))
    .add("ingredients_tags", ArrayType(StringType))
    .add("additives_tags", ArrayType(StringType))
    .add("event_time", TimestampType)
}
