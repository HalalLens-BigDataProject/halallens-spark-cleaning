package cleaning.processing

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object DataCleaner {

  // Turns a raw Open Food Facts product into the clean message of topic products-clean.
  def clean(raw: DataFrame, genericTags: Seq[String]): DataFrame = {

    val ingredients = IngredientNormalizer.normalize(IngredientExtractor.merged, genericTags)

    raw.select(
        col("code").cast("string").as("barcode"),
        col("product_name"),
        col("brands"),
        coalesce(col("countries_tags"), typedLit(Seq.empty[String])).as("countries"),
        ingredients.as("ingredients"),
        col("event_time"),
        lit(null).cast("string").as("request_id"),   // only set for web-app scan requests
        lit("dataset").as("source"))
      .withColumn("e_numbers", ENumberExtractor.extract(col("ingredients")))
  }
}
