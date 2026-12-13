# halallens-spark-cleaning

Spark Structured Streaming job (Spark 1) of the HalalLens pipeline.

This job reads raw Open Food Facts products from Kafka, merges and cleans ingredient and additive tags, extracts E-numbers, and publishes one cleaned message per product.

## Data Flow

```text
products-raw (Kafka)
        |
        v
[ halallens-spark-cleaning ]
        |
        v
products-clean-v5 (Kafka)
```

**Current scope:** Open Food Facts dataset products.

The `scan-requests` input is planned for a later integration. It is expected to produce the same cleaned output schema with `source = "scan"`.

---

## 1. Kafka Topics

The job uses the following Kafka topics:

| Topic | Direction | Purpose |
|---|---|---|
| `products-raw` | Input | Raw Open Food Facts product messages |
| `products-clean-v5` | Output | Cleaned product messages produced by this job |
| `products-raw-test-v5` | Test only | Isolated topic used for local testing |

The production pipeline reads from `products-raw` and writes to `products-clean-v5`.

The test topic `products-raw-test-v5` was used to validate the cleaning job without consuming the complete production input stream.

### Input: `products-raw`

Written by [`halallens-kafka-producer`](https://github.com/HalalLens-BigDataProject/halallens-kafka-producer).

Each Kafka message contains one raw Open Food Facts product as UTF-8 JSON.

| Field | Type | Description |
|---|---|---|
| `code` | string | Product barcode; kept as a string to preserve leading zeros |
| `product_name` | string or null | Product name |
| `brands` | string or null | Product brand or brands |
| `countries_tags` | array of strings | Country tags |
| `ingredients_text` | string | Original free-text ingredient description |
| `ingredients_tags` | array of strings | Ingredient tags and generic categories |
| `additives_tags` | array of strings | Additive tags; some E-numbers may appear only here |
| `event_time` | string | ISO-8601 UTC timestamp added by the producer |

Example timestamp:

```text
2026-12-05T15:44:12.345Z
```

The job reads the fields required for cleaning and preserves the original ingredient text and raw ingredient/additive arrays in the output.

---

## 2. Output: `products-clean-v5`

The job publishes one cleaned JSON message per product to the Kafka topic `products-clean-v5`.

### Output Schema

| Field | Type | Description |
|---|---|---|
| `barcode` | string | Product barcode, mapped from `code` |
| `product_name` | string or null | Original product name |
| `brands` | string or null | Original brand information |
| `ingredients_text` | string | Original free-text ingredient description |
| `raw_ingredients_tags` | array of strings | Original `ingredients_tags` before cleaning |
| `raw_additives_tags` | array of strings | Original `additives_tags` before cleaning |
| `countries` | array of strings | Mapped from `countries_tags`; null arrays become empty arrays |
| `ingredients` | array of strings | Merged, normalized ingredient and additive tags |
| `removed_ingredients` | array of strings | Generic category tags removed during normalization |
| `cleaning_warnings` | array of strings | Warnings about empty or unexpected ingredient entries |
| `e_numbers` | array of strings | E-number tags extracted from the cleaned ingredients |
| `event_time` | string | Original event timestamp, passed through unchanged |
| `request_id` | string or null | Null for dataset products |
| `source` | string | `dataset` for Open Food Facts products |

### Example Output

```json
{
  "barcode": "0000111301201",
  "product_name": "Canola Harvest Original Vegetable Oil Spread Tub",
  "brands": "Canola Harvest",
  "ingredients_text": "Original ingredient description",
  "raw_ingredients_tags": [
    "en:canola-oil",
    "en:water",
    "en:e322"
  ],
  "raw_additives_tags": [
    "en:e202",
    "en:e330"
  ],
  "countries": [
    "en:united-states"
  ],
  "ingredients": [
    "en:canola-oil",
    "en:water",
    "en:e322",
    "en:e202",
    "en:e330"
  ],
  "removed_ingredients": [],
  "cleaning_warnings": [],
  "e_numbers": [
    "en:e322",
    "en:e202",
    "en:e330"
  ],
  "event_time": "2026-12-05T10:00:10Z",
  "request_id": null,
  "source": "dataset"
}
```

The example is illustrative; actual product values depend on the input message.

---

## 3. Cleaning and Normalization Rules

The job applies the following processing steps:

1. **Merge ingredient and additive tags:** `ingredients_tags` and `additives_tags` are combined so that additives appearing only in the additive array are not missed.

2. **Normalize tags:** Ingredient tags are trimmed and converted to lowercase.

3. **Remove empty entries:** Null and empty ingredient entries are excluded from the cleaned ingredient list.

4. **Remove duplicates:** Duplicate tags are removed.

5. **Remove generic categories:** Tags listed in `cleaning.generic-tags` in `application.conf` are removed from the cleaned ingredient list and recorded in `removed_ingredients`.

6. **Generate cleaning warnings:** Empty or null entries and entries containing unexpected internal whitespace are reported in `cleaning_warnings`.

7. **Extract E-numbers:** E-number tags are extracted from the cleaned ingredients list.

The E-number extraction pattern supports numeric codes, alphabetic suffixes, and parenthesized Roman numeral suffixes.

Examples of supported formats:

```text
en:e322
en:e322i
en:e500ii
en:e160b(i)
en:e150a(ii)
```

Tags that do not match the extraction pattern are not included in `e_numbers`.

**Important:** The generic tag list is configurable. Its contents should be reviewed and agreed upon by the project team because removing a tag from the ingredient list affects the information passed to the classification stage.

---

## 4. Code Structure

| File | Responsibility |
|---|---|
| `config/SparkConfig` | Loads configuration and creates the Spark session |
| `ingestion/KafkaSource` | Reads raw product messages from Kafka or sample files |
| `processing/Schemas` | Defines the raw input schema |
| `processing/IngredientExtractor` | Merges ingredient and additive tags |
| `processing/IngredientNormalizer` | Normalizes tags, removes empty/generic entries and duplicates, and creates cleaning warnings |
| `processing/ENumberExtractor` | Extracts E-number tags |
| `processing/DataCleaner` | Builds the final cleaned product DataFrame |
| `output/KafkaSink` | Writes cleaned messages to Kafka or the console |
| `CleaningApp` | Main entry point for the streaming job |

---

## 5. Configuration

The configuration is defined in:

```text
src/main/resources/application.conf
```

### Main Settings

| Setting | Production value | Description |
|---|---|---|
| `source.mode` | `kafka` | Reads messages from Kafka |
| `sink.mode` | `kafka` | Writes cleaned messages to Kafka |
| `kafka.bootstrap-servers` | `localhost:9092` | Kafka broker address |
| `kafka.topic-input` | `products-raw` | Input Kafka topic |
| `kafka.topic-output` | `products-clean-v5` | Output Kafka topic |
| `kafka.starting-offsets` | `earliest` | Starting offset when no checkpoint exists |
| `spark.master` | `local[*]` | Runs Spark locally using available CPU cores |
| `sink.checkpoint-dir` | `target/checkpoint/cleaning-v5` | Streaming checkpoint directory |
| `sink.trigger-interval` | `5 seconds` | Streaming trigger interval |

### Environment Variable Overrides

The following environment variables can override configuration values:

| Variable | Purpose |
|---|---|
| `SOURCE_MODE` | Overrides `source.mode` |
| `SINK_MODE` | Overrides `sink.mode` |
| `KAFKA_BOOTSTRAP` | Overrides Kafka bootstrap servers |

The generic category list is configured under:

```hocon
cleaning {
  generic-tags = [
    "en:plant",
    "en:herb",
    "en:spice"
  ]
}
```

The list above is only a short example. Keep the complete project list in `application.conf`.

---

## 6. Requirements

The local development environment used for this job includes:

- JDK 17
- Scala 2.13.18
- Apache Spark 4.2.0 (Hadoop 3 build)
- Apache Kafka running locally or an accessible Kafka broker
- sbt
- IntelliJ IDEA or another Scala-compatible IDE

Make sure the Spark and Scala versions match the dependencies configured in `build.sbt`.

---

## 7. Running the Job

The following instructions describe how to run the job locally using Kafka as both the input source and output destination.

### Step 1: Start Kafka

Start your local Kafka broker.

For the local setup used during development, Kafka is available at:

```text
localhost:9092
```

Make sure the broker is running before starting the Spark application.

### Step 2: Create the Kafka Topics

Create the input and output topics if they do not already exist.

Using Kafka's `kafka-topics` command:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic products-raw --partitions 1 --replication-factor 1
```

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic products-clean-v5 --partitions 1 --replication-factor 1
```

On Windows, use the corresponding `.bat` script, usually located in Kafka's `bin/windows` directory:

```powershell
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic products-raw --partitions 1 --replication-factor 1
```

```powershell
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic products-clean-v5 --partitions 1 --replication-factor 1
```

If the topics already exist, Kafka may report that they already exist. You do not need to recreate them.

To list available topics:

```powershell
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --list
```

### Step 3: Verify the Application Configuration

Open:

```text
src/main/resources/application.conf
```

Check that the source and sink use Kafka:

```hocon
source {
  mode = "kafka"
  mode = ${?SOURCE_MODE}
}

kafka {
  bootstrap-servers = "localhost:9092"
  bootstrap-servers = ${?KAFKA_BOOTSTRAP}

  topic-input = "products-raw"
  topic-output = "products-clean-v5"

  starting-offsets = "earliest"
}

sink {
  mode = "kafka"
  mode = ${?SINK_MODE}

  checkpoint-dir = "target/checkpoint/cleaning-v5"
  trigger-interval = "5 seconds"
}

spark {
  master = "local[*]"
}
```

Make sure that no environment variable is unintentionally overriding the configured source, sink, or broker settings.

### Step 4: Start the Producer

Start the `halallens-kafka-producer` job or another producer that publishes raw product JSON messages to:

```text
products-raw
```

The Cleaning job needs incoming messages to process.

### Step 5: Run the Cleaning Application

From the project root directory, run:

```bash
sbt "runMain cleaning.CleaningApp"
```

Alternatively, in IntelliJ IDEA:

1. Open the `halallens-spark-cleaning` project.
2. Make sure the sbt project has loaded successfully.
3. Locate `CleaningApp`.
4. Run the main application.
5. Check the Run console for Spark and Kafka logs.

The application reads messages from `products-raw`, processes them using Spark Structured Streaming, and publishes the cleaned JSON messages to `products-clean-v5`.

### Step 6: Verify the Output Topic

Open another terminal and consume messages from the output topic:

```powershell
.\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic products-clean-v5 --from-beginning
```

You should see cleaned JSON messages containing fields such as:

```text
barcode
ingredients
removed_ingredients
cleaning_warnings
e_numbers
event_time
source
```

Verify that:

- Product messages are received.
- `ingredients` contains normalized tags.
- Original ingredient arrays are preserved in their raw fields.
- E-numbers are extracted.
- `event_time` is passed through unchanged.
- `source` is set to `dataset`.

---

## 8. Running Modes

The application supports configurable source and sink modes.

| Source mode | Sink mode | Behavior |
|---|---|---|
| `file` | `console` | Reads sample files and prints cleaned JSON to the console |
| `kafka` | `kafka` | Reads raw products from Kafka and writes cleaned products to Kafka |
| `kafka` | `console` | Reads from Kafka and prints cleaned JSON to the console |

For local testing, use isolated test topics and a separate checkpoint directory. Do not use the production input topic for experiments that may unintentionally consume or replay the full dataset.

---

## 9. Checkpoint Notes

Spark Structured Streaming uses checkpointing to keep track of streaming progress.

The configured checkpoint directory is:

```text
target/checkpoint/cleaning-v5
```

Keep the checkpoint directory stable between restarts of the same streaming query.

**Important:** Do not delete or replace the production checkpoint directory during normal restarts. A new or empty checkpoint may cause the application to start from the configured Kafka starting offset again.

The `starting-offsets` setting applies when a new query starts without an existing checkpoint. When a checkpoint is present, Spark uses the offsets stored in that checkpoint.

---

## 10. Current Limitations and Future Work

- The current implementation processes Open Food Facts dataset products.
- `scan-requests` integration is planned for a later stage.
- The generic category list requires agreement and review by the project team.
- The classifier is responsible for deciding whether ingredients are Halal, Haram, or Mushbooh; the Cleaning job only prepares and normalizes the ingredient data.

---

## 11. Related Repository

- [halallens-kafka-producer](https://github.com/HalalLens-BigDataProject/halallens-kafka-producer) — produces raw Open Food Facts product messages for the pipeline.