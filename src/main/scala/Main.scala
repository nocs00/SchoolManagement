import api.GraphqlApi
import config.AppConfig
import db.{ClickHouseDb, Database}
import messaging._
import org.testcontainers.containers.KafkaContainer
import repo._
import spark.VisitAggregator
import zio._
import zio.http._
import zio.kafka.consumer.Consumer

object Main extends ZIOAppDefault {

  override def run =
    (for {
      _ <- ZIO.attempt {
        import scala.sys.process._
        import scala.util.Try
        Try("lsof -ti:8080".!!.trim).toOption.filter(_.nonEmpty)
          .foreach(_.split("\n").foreach(pid => s"kill -9 $pid".!))
      }.ignore

      appConfig <- ZIO.service[AppConfig]

      kafka <- ZIO.service[KafkaContainer]
      val kafkaBootstrap = kafka.getBootstrapServers.replaceAll(".*://", "")

      visitRepo <- ZIO.service[VisitRepo]
      schoolRepo <- ZIO.service[SchoolRepo]
      mentorRepo <- ZIO.service[MentorRepo]
      pupilRepo <- ZIO.service[PupilRepo]
      visitHub <- ZIO.service[Hub[GraphqlApi.VisitEvent]]
      consumer <- ZIO.service[Consumer]
      stats <- ZIO.service[LifecycleStats]

      // Visit consumer + producer
      _ <- VisitConsumer.consume(visitRepo, visitHub)
        .tapError(e => ZIO.logError(s"Visit consumer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- DummyProducers.runVisits
        .tapError(e => ZIO.logError(s"Visit producer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- ZIO.logInfo("Visit producer/consumer started")

      // Lifecycle consumers (share the same Consumer instance via provide)
      _ <- LifecycleConsumer.consumeSchools(schoolRepo, stats).provide(ZLayer.succeed(consumer))
        .tapError(e => ZIO.logError(s"School consumer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- LifecycleConsumer.consumeMentors(mentorRepo, stats).provide(ZLayer.succeed(consumer))
        .tapError(e => ZIO.logError(s"Mentor consumer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- LifecycleConsumer.consumePupils(pupilRepo, stats).provide(ZLayer.succeed(consumer))
        .tapError(e => ZIO.logError(s"Pupil consumer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- ZIO.logInfo("Lifecycle consumers started")

      // Lifecycle producers
      _ <- DummyProducers.runSchools
        .tapError(e => ZIO.logError(s"School producer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- DummyProducers.runMentors
        .tapError(e => ZIO.logError(s"Mentor producer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- DummyProducers.runPupils
        .tapError(e => ZIO.logError(s"Pupil producer failed: ${e.getMessage}"))
        .retry(Schedule.fixed(3.seconds))
        .fork
      _ <- ZIO.logInfo("Lifecycle producers started")

      // Spark aggregator
      _ <- VisitAggregator.run(kafkaBootstrap)
        .tapError(e => ZIO.logError(s"Spark aggregator failed: ${e.getMessage}"))
        .retry(Schedule.fixed(5.seconds))
        .fork
      _ <- ZIO.logInfo("Spark visit aggregator started")

      routes <- ZIO.service[Routes[Any, Nothing]]
      unauthorizedResponse = Response(status = Status.Unauthorized, body = Body.fromString("""{"error":"Unauthorized"}"""), headers = Headers(Header.ContentType(MediaType.application.json)))
      authRoutes = Routes.fromIterable(
        routes.routes.map { route =>
          route.transform[Any] { handler =>
            Handler.fromFunctionZIO[Request] { req =>
              if (auth.AuthMiddleware.isPublic(req)) handler.runZIO(req)
              else auth.AuthMiddleware.check(req).orDie.flatMap {
                case Some(_) => handler.runZIO(req)
                case None => ZIO.succeed(unauthorizedResponse)
              }
            }
          }
        }
      )
      _ <- Server.serve(authRoutes).provide(Server.defaultWithPort(appConfig.server.port))
    } yield ()).provide(
      Database.transactorLayer,
      PupilRepoLive.layer,
      SchoolRepoLive.layer,
      MentorRepoLive.layer,
      StatsRepoLive.layer,
      ClickHouseDb.containerLayer,
      ClickHouseDb.connectionLayer,
      VisitRepoClickHouse.layer,
      KafkaServer.containerLayer,
      KafkaProducerLayer.layer,
      KafkaConsumerLayer.layer,
      GraphqlApi.visitHubLayer,
      GraphqlApi.routesLayer,
      LifecycleStats.layer,
      AppConfig.layer
    )
}
