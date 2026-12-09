package cleaning.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

object IngredientExtractor {

  // Step 1: collect every ingredient tag of a product into ONE list.
  // Some E-numbers (e.g. E471) exist only in additives_tags, so we merge both fields.
  def merged: Column =
    array_union(
      coalesce(col("ingredients_tags"), typedLit(Seq.empty[String])),
      coalesce(col("additives_tags"), typedLit(Seq.empty[String])))
}
