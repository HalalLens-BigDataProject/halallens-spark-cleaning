
package cleaning.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

case class NormalizationResult(
                                ingredients: Column,
                                removedIngredients: Column,
                                cleaningWarnings: Column
                              )

object IngredientNormalizer {

  def normalize(tags: Column, genericTags: Seq[String]): NormalizationResult = {

    val safeTags = coalesce(tags, typedLit(Seq.empty[String]))

    val genericTagArray = typedLit(
      genericTags
        .filter(_ != null)
        .map(_.trim.toLowerCase)
        .filter(_.nonEmpty)    )

    val tidied = transform(
      safeTags,
      x => lower(trim(x))
    )

    val emptyEntries = filter(
      safeTags,
      x => x.isNull || length(trim(x)) === 0
    )

    val nonEmpty = filter(
      tidied,
      x => x.isNotNull && length(x) > 0
    )

    val removed = array_distinct(
      filter(
        nonEmpty,
        x => array_contains(genericTagArray, x)
      )
    )

    val ingredients = array_distinct(
      filter(
        nonEmpty,
        x => !array_contains(genericTagArray, x)
      )
    )

    val emptyWarnings = transform(
      emptyEntries,
      _ => lit("Empty or null ingredient tag")
    )

    val whitespaceWarnings = transform(
      filter(nonEmpty, x => instr(x, " ") > 0),
      x => concat(
        lit("Unexpected internal whitespace: "),
        x
      )
    )

    val warnings = array_distinct(
      concat(emptyWarnings, whitespaceWarnings)
    )

    NormalizationResult(
      ingredients = ingredients,
      removedIngredients = removed,
      cleaningWarnings = warnings
    )
  }
}
