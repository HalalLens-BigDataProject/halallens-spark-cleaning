
package cleaning.processing

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object DataCleaner {

  def clean(raw: DataFrame, genericTags: Seq[String]): DataFrame = {

    val normalization = IngredientNormalizer.normalize(
      IngredientExtractor.merged,
      genericTags
    )

    raw.select(
        col("code").cast("string").as("barcode"),
        col("product_name"),
        col("brands"),

        col("ingredients_text"),

        col("ingredients_tags").as("raw_ingredients_tags"),
        col("additives_tags").as("raw_additives_tags"),

        coalesce(
          col("countries_tags"),
          typedLit(Seq.empty[String])
        ).as("countries"),

        normalization.ingredients.as("ingredients"),
        normalization.removedIngredients.as("removed_ingredients"),
        normalization.cleaningWarnings.as("cleaning_warnings"),

        col("event_time"),
        lit(null).cast("string").as("request_id"),
        lit("dataset").as("source")
      )
      .withColumn(
        "e_numbers",
        ENumberExtractor.extract(col("ingredients"))
      )
  }
}
