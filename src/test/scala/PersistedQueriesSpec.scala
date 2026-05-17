import caliban._
import caliban.schema.Schema.auto._
import caliban.schema.ArgBuilder.auto._
import caliban.wrappers.ApolloPersistedQueries
import caliban.InputValue
import caliban.Value.StringValue
import zio._
import zio.test._

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

object PersistedQueriesSpec extends ZIOSpecDefault {

  case class School(id: Int, name: String)
  case class TestQueries(schools: List[School])

  private val testSchools = List(School(1, "Springfield"), School(2, "Shelbyville"))
  private val api = graphQL(RootResolver(TestQueries(schools = testSchools)))

  private def sha256(query: String): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(query.getBytes(StandardCharsets.UTF_8))
    digest.map("%02x".format(_)).mkString
  }

  private val testQuery = "{ schools { id name } }"
  private val testHash = sha256(testQuery)

  private def makeRequest(query: Option[String] = None, hash: Option[String] = None): GraphQLRequest =
    GraphQLRequest(
      query = query,
      extensions = hash.map(h => Map(
        "persistedQuery" -> InputValue.ObjectValue(Map(
          "version" -> caliban.Value.IntValue(1),
          "sha256Hash" -> StringValue(h)
        ))
      ))
    )

  def spec = suite("Persisted Queries")(
    test("Step 1: Hash only (not cached) — returns PersistedQueryNotFound") {
      for {
        interpreter <- api.withWrapper(ApolloPersistedQueries.wrapper).interpreter
        response <- interpreter.executeRequest(makeRequest(hash = Some(testHash)))
      } yield assertTrue(
        response.errors.exists(_.msg.contains("PersistedQueryNotFound"))
      )
    },
    test("Step 2: Hash + query — executes and caches") {
      for {
        interpreter <- api.withWrapper(ApolloPersistedQueries.wrapper).interpreter
        _ <- interpreter.executeRequest(makeRequest(query = Some(testQuery), hash = Some(testHash)))
        response <- interpreter.executeRequest(makeRequest(hash = Some(testHash)))
      } yield assertTrue(
        response.errors.isEmpty,
        response.data.toString.contains("Springfield")
      )
    },
    test("Step 3: Wrong hash — rejects") {
      val wrongHash = "0" * 64
      for {
        interpreter <- api.withWrapper(ApolloPersistedQueries.wrapper).interpreter
        response <- interpreter.executeRequest(makeRequest(query = Some(testQuery), hash = Some(wrongHash)))
      } yield assertTrue(
        response.errors.exists(_.msg.contains("does not match"))
      )
    },
    test("Step 4: Normal query without extensions — still works") {
      for {
        interpreter <- api.withWrapper(ApolloPersistedQueries.wrapper).interpreter
        response <- interpreter.executeRequest(makeRequest(query = Some(testQuery)))
      } yield assertTrue(
        response.errors.isEmpty,
        response.data.toString.contains("Springfield")
      )
    },
    test("Step 5: Hash only without prior registration — PersistedQueryNotFound") {
      val newQuery = "{ schools { name } }"
      val newHash = sha256(newQuery)
      for {
        interpreter <- api.withWrapper(ApolloPersistedQueries.wrapper).interpreter
        response <- interpreter.executeRequest(makeRequest(hash = Some(newHash)))
      } yield assertTrue(
        response.errors.exists(_.msg.contains("PersistedQueryNotFound"))
      )
    }
  ) @@ TestAspect.sequential
}
