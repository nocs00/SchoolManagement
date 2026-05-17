import caliban._
import caliban.schema.Schema.auto._
import caliban.schema.ArgBuilder.auto._
import caliban.wrappers.{CostEstimation, Wrappers}
import zio._
import zio.test._

object QueryGuardsSpec extends ZIOSpecDefault {

  case class Node(value: String, child: Option[Node])
  case class TestQueries(node: Node)

  private def makeDeepNode(depth: Int): Node =
    if (depth <= 0) Node("leaf", None)
    else Node(s"level-$depth", Some(makeDeepNode(depth - 1)))

  private val api = graphQL(RootResolver(TestQueries(node = makeDeepNode(20))))

  def spec = suite("Query Guards")(
    test("Max depth — shallow query passes") {
      for {
        interpreter <- api.withWrapper(Wrappers.maxDepth(10)).interpreter
        response <- interpreter.executeRequest(GraphQLRequest(query = Some("{ node { value child { value } } }")))
      } yield assertTrue(response.errors.isEmpty)
    },
    test("Max depth — deep query rejected") {
      val deepQuery = "{ node { child { child { child { child { child { child { child { child { child { child { value } } } } } } } } } } } }"
      for {
        interpreter <- api.withWrapper(Wrappers.maxDepth(10)).interpreter
        response <- interpreter.executeRequest(GraphQLRequest(query = Some(deepQuery)))
      } yield assertTrue(
        response.errors.nonEmpty,
        response.errors.exists(_.msg.toLowerCase.contains("depth"))
      )
    },
    test("Max fields — few fields passes") {
      for {
        interpreter <- api.withWrapper(Wrappers.maxFields(50)).interpreter
        response <- interpreter.executeRequest(GraphQLRequest(query = Some("{ node { value } }")))
      } yield assertTrue(response.errors.isEmpty)
    },
    test("Max fields — too many fields rejected") {
      val manyFields = "{ " + (1 to 60).map(i => s"a$i: node { value }").mkString(" ") + " }"
      for {
        interpreter <- api.withWrapper(Wrappers.maxFields(50)).interpreter
        response <- interpreter.executeRequest(GraphQLRequest(query = Some(manyFields)))
      } yield assertTrue(
        response.errors.nonEmpty,
        response.errors.exists(_.msg.toLowerCase.contains("field"))
      )
    },
    test("Max complexity — simple query passes") {
      val costFn: caliban.execution.Field => Double = _ => 1.0
      for {
        interpreter <- api.withWrapper(CostEstimation.maxCost(500)(costFn)).interpreter
        response <- interpreter.executeRequest(GraphQLRequest(query = Some("{ node { value } }")))
      } yield assertTrue(response.errors.isEmpty)
    },
    test("Max complexity — expensive query rejected") {
      val costFn: caliban.execution.Field => Double = _ => 1.0
      val expensiveQuery = "{ " + (1 to 300).map(i => s"a$i: node { value child { value } }").mkString(" ") + " }"
      for {
        interpreter <- api.withWrapper(CostEstimation.maxCost(500)(costFn)).interpreter
        response <- interpreter.executeRequest(GraphQLRequest(query = Some(expensiveQuery)))
      } yield assertTrue(
        response.errors.nonEmpty,
        response.errors.exists(e => e.msg.toLowerCase.contains("cost") || e.msg.toLowerCase.contains("complex"))
      )
    }
  )
}
