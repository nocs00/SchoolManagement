package db

import cats.implicits._
import doobie._
import doobie.implicits._
import zio._
import zio.interop.catz._

object Database {

  val h2Url = "jdbc:h2:mem:app;MODE=PostgreSQL;DB_CLOSE_DELAY=-1"

  val transactorLayer: ZLayer[Any, Throwable, Transactor[Task]] =
    ZLayer.scoped {
      for {
        _ <- ZIO.acquireRelease(
          ZIO.attempt {
            val server = org.h2.tools.Server.createTcpServer("-tcpPort", "9093", "-tcpAllowOthers", "-ifNotExists")
            server.start()
            println(s"[H2] TCP server started on port ${server.getPort}")
            server
          }
        )(server => ZIO.succeed(server.stop()))
        xa <- ZIO.succeed(
          Transactor.fromDriverManager[Task](
            driver = "org.h2.Driver",
            url = h2Url,
            logHandler = None
          )
        )
        _ <- migrate(xa)
      } yield xa
    }

  private def migrate(xa: Transactor[Task]): Task[Unit] =
    (
      sql"""CREATE TABLE IF NOT EXISTS schools (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        email VARCHAR NOT NULL,
        code VARCHAR NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        date_closed TIMESTAMP
      )""".update.run >>
      sql"""CREATE TABLE IF NOT EXISTS mentors (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        last_name VARCHAR NOT NULL,
        email VARCHAR NOT NULL,
        licence_nr VARCHAR NOT NULL,
        school_id INT NOT NULL REFERENCES schools(id),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        date_quit TIMESTAMP
      )""".update.run >>
      sql"""CREATE TABLE IF NOT EXISTS pupils (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        last_name VARCHAR NOT NULL,
        email VARCHAR NOT NULL,
        school_id INT NOT NULL REFERENCES schools(id),
        date_joined DATE NOT NULL,
        date_quit TIMESTAMP,
        mentor_id INT REFERENCES mentors(id),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )""".update.run >>
      // Seed schools
      sql"INSERT INTO schools (name, email, code) VALUES ('Springfield Elementary', 'info@springfield.edu', 'SPR-001')".update.run >>
      sql"INSERT INTO schools (name, email, code) VALUES ('Shelbyville Academy', 'contact@shelbyville.edu', 'SHE-002')".update.run >>
      sql"INSERT INTO schools (name, email, code) VALUES ('Capital City School', 'admin@capitalcity.edu', 'CAP-003')".update.run >>
      // Seed mentors
      sql"INSERT INTO mentors (name, last_name, email, licence_nr, school_id) VALUES ('John', 'Doe', 'john.doe@mentors.com', 'LIC-2024-001', 1)".update.run >>
      sql"INSERT INTO mentors (name, last_name, email, licence_nr, school_id) VALUES ('Jane', 'Williams', 'jane.williams@mentors.com', 'LIC-2024-002', 2)".update.run >>
      // Seed pupils
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id) VALUES ('Alice', 'Smith', 'alice@school.com', 1, '2023-09-01', 1)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id) VALUES ('Bob', 'Johnson', 'bob@school.com', 1, '2023-09-01', 1)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id) VALUES ('Charlie', 'Brown', 'charlie@school.com', 2, '2024-01-15', 2)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, date_quit, mentor_id) VALUES ('Diana', 'Prince', 'diana@school.com', 2, '2023-09-01', '2024-06-30', 2)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined) VALUES ('Eve', 'Adams', 'eve@school.com', 3, '2024-02-01')".update.run >>
      // Aggregation tables for Spark (partitioned by minute_bucket)
      sql"""CREATE TABLE IF NOT EXISTS visit_stats_global (
        minute_bucket TIMESTAMP NOT NULL,
        visit_count BIGINT NOT NULL
      )""".update.run >>
      sql"""CREATE TABLE IF NOT EXISTS visit_stats_per_pupil (
        pupil_id INT NOT NULL,
        minute_bucket TIMESTAMP NOT NULL,
        visit_count BIGINT NOT NULL
      )""".update.run >>
      sql"""CREATE TABLE IF NOT EXISTS lifecycle_stats (
        minute_bucket TIMESTAMP NOT NULL,
        topic VARCHAR NOT NULL,
        action VARCHAR NOT NULL,
        event_count BIGINT NOT NULL
      )""".update.run
    ).transact(xa).void
}
