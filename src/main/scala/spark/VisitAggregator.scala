package spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, Trigger}
import org.apache.spark.sql.types._
import zio._

object VisitAggregator {

  private val h2Url = "jdbc:h2:mem:app;MODE=PostgreSQL;DB_CLOSE_DELAY=-1"
  private val h2Props = new java.util.Properties()
  h2Props.setProperty("driver", "org.h2.Driver")

  private val visitSchema = new StructType()
    .add("pupilId", IntegerType)
    .add("action", StringType)
    .add("eventTs", StringType)

  def run(kafkaBootstrap: String): Task[Unit] =
    ZIO.attemptBlocking {
      val spark = SparkSession.builder()
        .master("local[2]")
        .appName("VisitAggregator")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "localhost")
        .getOrCreate()

      spark.sparkContext.setLogLevel("WARN")

      val kafkaStream = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafkaBootstrap)
        .option("subscribe", "visits")
        .option("startingOffsets", "latest")
        .load()

      val visits = kafkaStream
        .selectExpr("CAST(value AS STRING) as json")
        .select(from_json(col("json"), visitSchema).as("data"))
        .select(
          col("data.pupilId").as("pupil_id"),
          col("data.action"),
          to_timestamp(col("data.eventTs"), "yyyy-MM-dd HH:mm:ss").as("event_ts")
        )
        .withColumn("minute_bucket", date_trunc("minute", col("event_ts")))
        .withWatermark("event_ts", "1 minute")

      // Global total visits - 1 minute bucket, triggered every 5 sec
      val globalAgg = visits
        .groupBy(col("minute_bucket"))
        .agg(count("*").as("visit_count"))

      // Per-pupil total visits - 1 minute bucket, triggered every 10 sec
      val perPupilAgg = visits
        .groupBy(col("pupil_id"), col("minute_bucket"))
        .agg(count("*").as("visit_count"))

      globalAgg.writeStream
        .outputMode(OutputMode.Update())
        .trigger(Trigger.ProcessingTime("5 seconds"))
        .foreachBatch { (batch: DataFrame, _: Long) =>
          if (!batch.isEmpty) {
            batch.show(truncate = false)
            println(s"[VisitAggregator] Writing ${batch.count()} global aggregate rows")
            batch.write.mode("append").jdbc(h2Url, "visit_stats_global", h2Props)
          }
        }
        .start()

      perPupilAgg.writeStream
        .outputMode(OutputMode.Update())
        .trigger(Trigger.ProcessingTime("10 seconds"))
        .foreachBatch { (batch: DataFrame, _: Long) =>
          if (!batch.isEmpty) {
            batch.show(truncate = false)
            println(s"[VisitAggregator] Writing ${batch.count()} per-pupil aggregate rows")
            batch.write.mode("append").jdbc(h2Url, "visit_stats_per_pupil", h2Props)
          }
        }
        .start()

      spark.streams.awaitAnyTermination()
    }
}
