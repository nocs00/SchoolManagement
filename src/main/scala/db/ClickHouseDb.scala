package db

import org.testcontainers.clickhouse.ClickHouseContainer
import zio._

import java.sql.Connection

object ClickHouseDb {

  val containerLayer: ZLayer[Any, Throwable, ClickHouseContainer] =
    ZLayer.scoped {
      ZIO.acquireRelease(
        ZIO.attempt {
          import scala.sys.process._
          import scala.util.Try
          // Kill leftover containers from previous crashed runs
          Try("docker ps -q --filter label=app=something-visits".!!.trim).toOption
            .filter(_.nonEmpty)
            .foreach(_.split("\n").foreach(id => s"docker rm -f $id".!))

          val container = new ClickHouseContainer("clickhouse/clickhouse-server:24.3-alpine")
          container.withLabel("app", "something-visits")
          container.start()
          container
        }
      )(c => ZIO.succeed(c.stop()))
    }

  val connectionLayer: ZLayer[ClickHouseContainer, Throwable, Connection] =
    ZLayer.scoped {
      for {
        container <- ZIO.service[ClickHouseContainer]
        conn <- ZIO.acquireRelease(
          ZIO.attempt {
            val conn = java.sql.DriverManager.getConnection(
              container.getJdbcUrl + "?http_connection_provider=HTTP_URL_CONNECTION",
              container.getUsername,
              container.getPassword
            )
            // Create visits table with MergeTree engine
            val stmt = conn.createStatement()
            stmt.execute(
              """CREATE TABLE IF NOT EXISTS visits (
                |  id UInt64,
                |  pupil_id UInt32,
                |  date Date,
                |  entered_at Nullable(DateTime),
                |  left_at Nullable(DateTime),
                |  event_ts DateTime
                |) ENGINE = MergeTree()
                |PARTITION BY toYYYYMM(date)
                |ORDER BY (pupil_id, date, id)
                |""".stripMargin
            )
            stmt.close()
            conn
          }
        )(c => ZIO.succeed(c.close()))
      } yield conn
    }
}
