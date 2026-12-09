package cleaning.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

object IngredientNormalizer {

  // Step 2: tidy the list
  //   - trim spaces and lower-case every tag
  //   - drop empty tags
  //   - drop generic category tags (en:plant, en:oil-and-fat, ...) and duplicates
  def normalize(tags: Column, genericTags: Seq[String]): Column = {
    val tidied   = transform(tags, x => lower(trim(x)))
    val nonEmpty = filter(tidied, x => x.isNotNull && length(x) > 0)
    array_except(nonEmpty, typedLit(genericTags))
  }
}
