package cleaning.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

object IngredientExtractor {

  def merged: Column =
    array_union(
      coalesce(col("ingredients_tags"), typedLit(Seq.empty[String])),
      coalesce(col("additives_tags"), typedLit(Seq.empty[String])))
}
