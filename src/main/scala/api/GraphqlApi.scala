package api

import caliban._
import caliban.quick._
import caliban.schema.{ArgBuilder, Schema}
import repo.UserRepo
import zio._
import zio.http._

object GraphqlApi {
  import Schema.auto._
  import ArgBuilder.auto._

  def make(repo: UserRepo, hub: Hub[UserEvent]): GraphQL[Any] =
    graphQL(RootResolver(
      Queries.make(repo),
      Mutations.make(repo, hub),
      Subscriptions.make(hub)
    ))

  val routesLayer: ZLayer[UserRepo, CalibanError.ValidationError, Routes[Any, Nothing]] =
    ZLayer {
      for {
        repo <- ZIO.service[UserRepo]
        hub <- Hub.unbounded[UserEvent]
        api = make(repo, hub)
        interpreter <- api.interpreter
        graphiqlHtml <- ZIO.attemptBlocking(scala.io.Source.fromResource("graphiql.html").mkString).orDie
      } yield QuickAdapter(interpreter).routes("/graphql", webSocketPath = Some("/ws")) ++
        Routes(
          Method.GET / "graphiql" -> Handler.fromResponse(
            Response(body = Body.fromString(graphiqlHtml), headers = Headers(Header.ContentType(MediaType.text.html)))
          ),
          Method.GET / "schema" -> Handler.fromResponse(
            Response(body = Body.fromString(api.render), headers = Headers(Header.ContentType(MediaType.text.plain)))
          )
        )
    }
}
