import api.GraphqlApi
import db.Database
import repo._
import zio._
import zio.http._

object Main extends ZIOAppDefault {

  override def run =
    ZIO.serviceWithZIO[Routes[Any, Nothing]](routes =>
      Server.serve(routes).provide(Server.defaultWithPort(8080))
    ).provide(
      Database.transactorLayer,
      PupilRepoLive.layer,
      SchoolRepoLive.layer,
      MentorRepoLive.layer,
      VisitRepoLive.layer,
      GraphqlApi.routesLayer
    )
}
