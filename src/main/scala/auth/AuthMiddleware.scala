package auth

import zio._
import zio.http.Request

object AuthMiddleware {

  private val publicPaths = Set("/login", "/health", "/dashboard", "/graphiql", "/ws")

  def check(request: Request): Task[Option[UserInfo]] = {
    val token = AuthService.extractToken(
      request.rawHeader("Authorization")
        .orElse(request.url.queryParams.queryParam("token"))
    )
    token match {
      case Some(t) => AuthService.validate(t)
      case None => ZIO.none
    }
  }

  def isPublic(request: Request): Boolean = {
    val path = request.url.path.toString
    publicPaths.exists(p => path == p || path.startsWith(p + "/") || path.startsWith(p + "?"))
  }
}
