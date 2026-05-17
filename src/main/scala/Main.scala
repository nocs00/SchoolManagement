import api.GraphqlApi
import db.Database
import messaging._
import repo._
import zio._
import zio.http._

object Main extends ZIOAppDefault {

  override def run =
    (for {
      visitRepo <- ZIO.service[VisitRepo]
      visitHub <- ZIO.service[Hub[GraphqlApi.VisitEvent]]

      // Start Kafka consumer (persists visits + notifies subscriptions)
      _ <- VisitConsumer.consume(visitRepo, visitHub).forkDaemon
      _ <- ZIO.logInfo("Kafka visit consumer started")

      // Start dummy producer (emits 10 visits per minute)
      _ <- DummyVisitsProducer.run.forkDaemon
      _ <- ZIO.logInfo("Dummy visits producer started")

      // Start HTTP server
      routes <- ZIO.service[Routes[Any, Nothing]]
      _ <- Server.serve(routes).provide(Server.defaultWithPort(8080))
    } yield ()).provide(
      Database.transactorLayer,
      PupilRepoLive.layer,
      SchoolRepoLive.layer,
      MentorRepoLive.layer,
      VisitRepoLive.layer,
      EmbeddedKafkaServer.layer,
      DummyVisitsProducer.producerLayer,
      VisitConsumer.consumerLayer,
      GraphqlApi.visitHubLayer,
      GraphqlApi.routesLayer
    )
}
