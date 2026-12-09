package cleaning.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

object ENumberExtractor {

  // Step 3: pick the E-numbers out of the clean ingredient list.
  def extract(ingredients: Column): Column =
    filter(ingredients, x => x.rlike("^en:e[0-9]+[a-z]*$"))
}
