import api.GraphqlApi
import db.{ClickHouseDb, Database}
import messaging._
import org.testcontainers.containers.KafkaContainer
import repo._
import spark.VisitAggregator
import zio._
import zio.http._

object Main extends ZIOAppDefault {

  override def run =
    (for {
      _ <- ZIO.attempt {
        import scala.sys.process._
        import scala.util.Try
        Try("lsof -ti:8080".!!.trim).toOption.filter(_.nonEmpty)
          .foreach(_.split("\n").foreach(pid => s"kill -9 $pid".!))
      }.ignore

      kafka <- ZIO.service[KafkaContainer]
      val kafkaBootstrap = kafka.getBootstrapServers.replaceAll(".*://", "")

      visitRepo <- ZIO.service[VisitRepo]
      visitHub <- ZIO.service[Hub[GraphqlApi.VisitEvent]]

      _ <- VisitConsumer.consume(visitRepo, visitHub)
        .tapError(e => ZIO.logError(s"Consumer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- ZIO.logInfo("Kafka visit consumer started")

      _ <- DummyVisitsProducer.run
        .tapError(e => ZIO.logError(s"Producer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- ZIO.logInfo("Dummy visits producer started")

      // Start Spark aggregator
      _ <- VisitAggregator.run(kafkaBootstrap)
        .tapError(e => ZIO.logError(s"Spark aggregator failed: ${e.getMessage}"))
        .retry(Schedule.fixed(5.seconds))
        .fork
      _ <- ZIO.logInfo("Spark visit aggregator started")

      routes <- ZIO.service[Routes[Any, Nothing]]
      _ <- Server.serve(routes).provide(Server.defaultWithPort(8080))
    } yield ()).provide(
      // PostgreSQL (H2 in-memory)
      Database.transactorLayer,
      PupilRepoLive.layer,
      SchoolRepoLive.layer,
      MentorRepoLive.layer,
      StatsRepoLive.layer,
      // ClickHouse (Testcontainers)
      ClickHouseDb.containerLayer,
      ClickHouseDb.connectionLayer,
      VisitRepoClickHouse.layer,
      // Kafka (Testcontainers)
      KafkaServer.containerLayer,
      DummyVisitsProducer.producerLayer,
      VisitConsumer.consumerLayer,
      // GraphQL
      GraphqlApi.visitHubLayer,
      GraphqlApi.routesLayer
    )
}
