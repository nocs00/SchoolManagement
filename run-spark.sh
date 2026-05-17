#!/bin/bash
# Run the Spark aggregator job separately from the main app.
#
# Usage:
#   ./run-spark.sh <kafka-bootstrap> [jdbc-url]
#
# Examples:
#   Dev (in-process):
#     ./run-spark.sh localhost:39565
#
#   Production (spark-submit to cluster):
#     spark-submit \
#       --class spark.VisitAggregator \
#       --master yarn \
#       --deploy-mode cluster \
#       --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.4 \
#       target/scala-2.13/something_2.13-0.1.0-SNAPSHOT.jar \
#       kafka-broker1:9092,kafka-broker2:9092 \
#       jdbc:postgresql://db-host:5432/app

KAFKA_BOOTSTRAP=${1:-"localhost:9092"}
JDBC_URL=${2:-"jdbc:h2:tcp://localhost:9093/mem:app;MODE=PostgreSQL"}

SPARK_JAVA_OPTS="--add-opens=java.base/java.lang=ALL-UNNAMED \
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
--add-opens=java.base/java.io=ALL-UNNAMED \
--add-opens=java.base/java.net=ALL-UNNAMED \
--add-opens=java.base/java.nio=ALL-UNNAMED \
--add-opens=java.base/java.util=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
--add-opens=java.base/sun.security.action=ALL-UNNAMED \
--add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"

echo "Starting Spark VisitAggregator..."
echo "  Kafka: $KAFKA_BOOTSTRAP"
echo "  JDBC:  $JDBC_URL"

exec sbt "runMain spark.VisitAggregator $KAFKA_BOOTSTRAP $JDBC_URL" \
  -J"$SPARK_JAVA_OPTS"
