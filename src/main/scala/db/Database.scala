package db

import cats.implicits._
import doobie._
import doobie.implicits._
import zio._
import zio.interop.catz._

object Database {

  val transactorLayer: ZLayer[Any, Throwable, Transactor[Task]] =
    ZLayer.scoped {
      for {
        xa <- ZIO.succeed(
          Transactor.fromDriverManager[Task](
            driver = "org.h2.Driver",
            url = "jdbc:h2:mem:app;MODE=PostgreSQL;DB_CLOSE_DELAY=-1",
            logHandler = None
          )
        )
        _ <- migrate(xa)
      } yield xa
    }

  private def migrate(xa: Transactor[Task]): Task[Unit] =
    (
      sql"""CREATE TABLE IF NOT EXISTS users (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        last_name VARCHAR NOT NULL,
        email VARCHAR NOT NULL
      )""".update.run >>
      sql"INSERT INTO users (name, last_name, email) VALUES ('Alice', 'Smith', 'alice@example.com')".update.run >>
      sql"INSERT INTO users (name, last_name, email) VALUES ('Bob', 'Johnson', 'bob@example.com')".update.run >>
      sql"INSERT INTO users (name, last_name, email) VALUES ('Charlie', 'Brown', 'charlie@example.com')".update.run >>
      sql"INSERT INTO users (name, last_name, email) VALUES ('Diana', 'Prince', 'diana@example.com')".update.run >>
      sql"INSERT INTO users (name, last_name, email) VALUES ('Eve', 'Adams', 'eve@example.com')".update.run
    ).transact(xa).void
}
