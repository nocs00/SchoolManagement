package config

import zio._

case class GraphqlCostConfig(
  default: Double,
  relation: Double,
  visits: Double,
  pupilsList: Double
)

case class GraphqlConfig(
  maxDepth: Int,
  maxFields: Int,
  maxCost: Double,
  cost: GraphqlCostConfig
)

case class ServerConfig(port: Int)

case class AppConfig(graphql: GraphqlConfig, server: ServerConfig)

object AppConfig {
  val layer: ZLayer[Any, Throwable, AppConfig] =
    ZLayer(ZIO.attempt {
      val conf = com.typesafe.config.ConfigFactory.load()
      AppConfig(
        graphql = GraphqlConfig(
          maxDepth = conf.getInt("app.graphql.max-depth"),
          maxFields = conf.getInt("app.graphql.max-fields"),
          maxCost = conf.getDouble("app.graphql.max-cost"),
          cost = GraphqlCostConfig(
            default = conf.getDouble("app.graphql.cost.default"),
            relation = conf.getDouble("app.graphql.cost.relation"),
            visits = conf.getDouble("app.graphql.cost.visits"),
            pupilsList = conf.getDouble("app.graphql.cost.pupils-list")
          )
        ),
        server = ServerConfig(port = conf.getInt("app.server.port"))
      )
    })
}
