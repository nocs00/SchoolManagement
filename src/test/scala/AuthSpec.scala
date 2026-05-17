import auth.AuthService
import zio._
import zio.test._

object AuthSpec extends ZIOSpecDefault {

  def spec = suite("Authentication")(
    test("Login with valid credentials returns token") {
      for {
        result <- AuthService.login("admin", "admin123")
      } yield assertTrue(result.isDefined)
    },
    test("Login with invalid credentials returns None") {
      for {
        result <- AuthService.login("admin", "wrong")
      } yield assertTrue(result.isEmpty)
    },
    test("Login with unknown user returns None") {
      for {
        result <- AuthService.login("unknown", "pass")
      } yield assertTrue(result.isEmpty)
    },
    test("Valid token can be validated") {
      for {
        token <- AuthService.login("admin", "admin123").map(_.get)
        user <- AuthService.validate(token)
      } yield assertTrue(
        user.isDefined,
        user.get.username == "admin",
        user.get.role == "admin"
      )
    },
    test("Invalid token returns None") {
      for {
        user <- AuthService.validate("invalid.token.here")
      } yield assertTrue(user.isEmpty)
    },
    test("Viewer role is correctly assigned") {
      for {
        token <- AuthService.login("viewer", "viewer123").map(_.get)
        user <- AuthService.validate(token)
      } yield assertTrue(
        user.get.username == "viewer",
        user.get.role == "viewer"
      )
    },
    test("extractToken parses Bearer header") {
      val token = AuthService.extractToken(Some("Bearer abc123"))
      assertTrue(token.contains("abc123"))
    },
    test("extractToken returns None for missing header") {
      val token = AuthService.extractToken(None)
      assertTrue(token.isEmpty)
    }
  )
}
