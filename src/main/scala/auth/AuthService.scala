package auth

import pdi.jwt.{JwtAlgorithm, JwtCirce, JwtClaim}
import zio._

import java.time.Instant

case class UserInfo(username: String, role: String)

object AuthService {

  private val secretKey = "school-platform-secret-key-change-in-production"
  private val algorithm = JwtAlgorithm.HS256
  private val tokenExpiry = 3600 * 24 // 24 hours

  // Hardcoded users for demo
  private val users = Map(
    "admin" -> ("admin123", "admin"),
    "viewer" -> ("viewer123", "viewer")
  )

  def login(username: String, password: String): Task[Option[String]] =
    ZIO.succeed {
      users.get(username).filter(_._1 == password).map { case (_, role) =>
        val claim = JwtClaim(
          subject = Some(username),
          issuedAt = Some(Instant.now().getEpochSecond),
          expiration = Some(Instant.now().getEpochSecond + tokenExpiry),
          content = s"""{"role":"$role"}"""
        )
        JwtCirce.encode(claim, secretKey, algorithm)
      }
    }

  def validate(token: String): Task[Option[UserInfo]] =
    ZIO.succeed {
      JwtCirce.decode(token, secretKey, Seq(algorithm)).toOption.map { claim =>
        val role = io.circe.parser.parse(claim.content)
          .flatMap(_.hcursor.get[String]("role"))
          .getOrElse("viewer")
        UserInfo(claim.subject.getOrElse("unknown"), role)
      }
    }

  def extractToken(authHeader: Option[String]): Option[String] =
    authHeader.flatMap { h =>
      if (h.startsWith("Bearer ")) Some(h.substring(7))
      else None
    }
}
