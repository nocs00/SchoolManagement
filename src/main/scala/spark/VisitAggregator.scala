package spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, Trigger}
import org.apache.spark.sql.types._

/**
 * Standalone Spark Structured Streaming job.
 * Run via: spark-submit --class spark.VisitAggregator <jar> <kafka-bootstrap> <jdbc-url>
 *
 * Or in dev mode (in-process): sbt "runMain spark.VisitAggregator <kafka-bootstrap> <jdbc-url>"
 */
object VisitAggregator {

  private val visitSchema = new StructType()
    .add("pupilId", IntegerType)
    .add("action", StringType)
    .add("eventTs", StringType)

  private val lifecycleSchema = new StructType()
    .add("action", StringType)
    .add("eventTs", StringType)

  def main(args: Array[String]): Unit = {
    val kafkaBootstrap = args.headOption.getOrElse {
      System.err.println("Usage: VisitAggregator <kafka-bootstrap-servers> [jdbc-url]")
      System.err.println("Example: VisitAggregator localhost:9092 jdbc:h2:mem:app;MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
      System.exit(1)
      ""
    }
    val jdbcUrl = args.lift(1).getOrElse("jdbc:h2:tcp://localhost:9093/mem:app;MODE=PostgreSQL")

    val dbProps = new java.util.Properties()
    dbProps.setProperty("driver", "org.h2.Driver")

    val spark = SparkSession.builder()
      .appName("VisitAggregator")
      .config("spark.master", sys.props.getOrElse("spark.master", "local[4]"))
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // --- Visit streams ---
    val visitStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribe", "visits")
      .option("startingOffsets", "latest")
      .load()

    val visits = visitStream
      .selectExpr("CAST(value AS STRING) as json")
      .select(from_json(col("json"), visitSchema).as("data"))
      .select(
        col("data.pupilId").as("pupil_id"),
        col("data.action"),
        to_timestamp(col("data.eventTs"), "yyyy-MM-dd HH:mm:ss").as("event_ts")
      )
      .withColumn("minute_bucket", date_trunc("minute", col("event_ts")))
      .withWatermark("event_ts", "1 minute")

    val globalAgg = visits
      .groupBy(col("minute_bucket"))
      .agg(count("*").as("visit_count"))

    val perPupilAgg = visits
      .groupBy(col("pupil_id"), col("minute_bucket"))
      .agg(count("*").as("visit_count"))

    globalAgg.writeStream
      .outputMode(OutputMode.Update())
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch { (batch: DataFrame, _: Long) =>
        if (!batch.isEmpty) batch.write.mode("append").jdbc(jdbcUrl, "visit_stats_global", dbProps)
      }
      .start()

    perPupilAgg.writeStream
      .outputMode(OutputMode.Update())
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .foreachBatch { (batch: DataFrame, _: Long) =>
        if (!batch.isEmpty) batch.write.mode("append").jdbc(jdbcUrl, "visit_stats_per_pupil", dbProps)
      }
      .start()

    // --- Lifecycle streams ---
    val lifecycleStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribe", "schools,mentors,pupils")
      .option("startingOffsets", "latest")
      .load()

    val lifecycleEvents = lifecycleStream
      .selectExpr("CAST(topic AS STRING) as topic", "CAST(value AS STRING) as json")
      .select(
        col("topic"),
        from_json(col("json"), lifecycleSchema).as("data")
      )
      .select(
        col("topic"),
        col("data.action").as("action"),
        to_timestamp(col("data.eventTs"), "yyyy-MM-dd HH:mm:ss").as("event_ts")
      )
      .withColumn("minute_bucket", date_trunc("minute", col("event_ts")))
      .withWatermark("event_ts", "1 minute")

    val lifecycleAgg = lifecycleEvents
      .groupBy(col("minute_bucket"), col("topic"), col("action"))
      .agg(count("*").as("event_count"))

    lifecycleAgg.writeStream
      .outputMode(OutputMode.Update())
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch { (batch: DataFrame, _: Long) =>
        if (!batch.isEmpty) batch.write.mode("append").jdbc(jdbcUrl, "lifecycle_stats", dbProps)
      }
      .start()

    println(s"[VisitAggregator] Started. Kafka: $kafkaBootstrap, JDBC: $jdbcUrl")
    spark.streams.awaitAnyTermination()
  }
}
