# halallens-spark-cleaning

Spark Structured Streaming job (Spark 1) of the HalalLens pipeline.
It reads raw Open Food Facts products, merges and cleans their ingredient tags,
extracts E-numbers, and publishes one clean message per product.

```
products-raw (Kafka)  ->  [ this job ]  ->  products-clean (Kafka)
```

Status: dataset products only. `scan-requests` (web app) will be added next and
will produce the same output shape with `source = "scan"`.

## Input: topic `products-raw`

Written by [`halallens-kafka-producer`](https://github.com/HalalLens-BigDataProject/halallens-kafka-producer).
One raw Open Food Facts product per message (key = null, value = JSON, UTF-8),
plus `event_time` added by the producer (the time the message was sent).

| Field | Type | Notes |
|---|---|---|
| `code` | string | barcode, kept as string (leading zeros) |
| `product_name` | string or null | null in a few products |
| `brands` | string or null | may hold several brands separated by commas |
| `countries_tags` | array of string | |
| `ingredients_text` | string | free text; not used yet |
| `ingredients_tags` | array of string | ingredients and generic categories mixed |
| `additives_tags` | array of string | some E-numbers appear only here; may be `[]` |
| `event_time` | string, ISO-8601 UTC | `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'`, e.g. `2026-12-05T15:44:12.345Z` |

Only the fields marked as used are read; the rest is ignored.
## Output: topic `products-clean`

| Field | Type | Notes |
|---|---|---|
| `barcode` | string | from `code` |
| `product_name` | string | |
| `brands` | string | |
| `countries` | array of string | from `countries_tags` |
| `ingredients` | array of string | merged, trimmed, lower-case, no duplicates, no generic categories |
| `e_numbers` | array of string | the E-numbers found in `ingredients` |
| `event_time` | string, ISO-8601 UTC | passed through unchanged |
| `request_id` | string or null | null for dataset products |
| `source` | string | `dataset` (later also `scan`) |

Example (product `0000111301201`):

```json
{
  "barcode": "0000111301201",
  "product_name": "Canola Harvest® Original Vegetable Oil Spread Tub",
  "brands": "Canola Harvest",
  "countries": ["en:united-states"],
  "ingredients": ["en:canola-oil", "en:rapeseed-oil", "en:water", "en:palm-oil", "...", "en:e322", "en:e202", "en:e330", "en:e471"],
  "e_numbers": ["en:e322", "en:e322i", "en:e202", "en:e330", "en:e160ai", "en:e160a", "en:e471"],
  "event_time": "2026-12-05T10:00:10Z",
  "request_id": null,
  "source": "dataset"
}
```

## Cleaning rules

1. Merge `ingredients_tags` and `additives_tags` (E471 exists only in `additives_tags` for some products).
2. Trim and lower-case every tag; drop empty ones; remove duplicates.
3. Remove generic category tags (`en:plant`, `en:oil-and-fat`, ...). The list is in
   `application.conf` under `cleaning.generic-tags`.
4. Tags that look broken (e.g. `en:cocoa dark chocolate`) are kept as they are; they will
   be reported as unknown by the classifier.
5. Extract E-numbers with the pattern `en:e<digits><letters>`.

## Code structure

| File | Job |
|---|---|
| `config/SparkConfig` | reads `application.conf`, creates the Spark session |
| `ingestion/KafkaSource` | reads raw products (Kafka topic or sample files) |
| `processing/Schemas` | column names and types of the raw message |
| `processing/IngredientExtractor` | merges `ingredients_tags` and `additives_tags` |
| `processing/IngredientNormalizer` | trims, lower-cases, removes empty/generic tags and duplicates |
| `processing/ENumberExtractor` | extracts E-numbers from the clean list |
| `processing/DataCleaner` | builds the final clean message from the pieces above |
| `output/KafkaSink` | writes clean products (Kafka topic or console) |
| `CleaningApp` | entry point: read, clean, write |

## Configuration

| Setting | Default | Switch to |
|---|---|---|
| `source.mode` | `file` (reads `sample/raw`) | `kafka` |
| `sink.mode` | `console` (prints JSON) | `kafka` |

Environment variables `SOURCE_MODE`, `SINK_MODE`, `KAFKA_BOOTSTRAP` override them.

## Run

Requires JDK 17, Scala 2.13.18, Spark 3.4.4.

```
sbt "runMain cleaning.CleaningApp"
```

