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
      sql"""CREATE TABLE IF NOT EXISTS schools (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        email VARCHAR NOT NULL,
        code VARCHAR NOT NULL
      )""".update.run >>
      sql"""CREATE TABLE IF NOT EXISTS mentors (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        last_name VARCHAR NOT NULL,
        email VARCHAR NOT NULL,
        licence_nr VARCHAR NOT NULL
      )""".update.run >>
      sql"""CREATE TABLE IF NOT EXISTS pupils (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL,
        last_name VARCHAR NOT NULL,
        email VARCHAR NOT NULL,
        school_id INT NOT NULL REFERENCES schools(id),
        date_joined DATE NOT NULL,
        date_quit DATE,
        mentor_id INT REFERENCES mentors(id)
      )""".update.run >>
      // Seed schools
      sql"INSERT INTO schools (name, email, code) VALUES ('Springfield Elementary', 'info@springfield.edu', 'SPR-001')".update.run >>
      sql"INSERT INTO schools (name, email, code) VALUES ('Shelbyville Academy', 'contact@shelbyville.edu', 'SHE-002')".update.run >>
      sql"INSERT INTO schools (name, email, code) VALUES ('Capital City School', 'admin@capitalcity.edu', 'CAP-003')".update.run >>
      // Seed mentors
      sql"INSERT INTO mentors (name, last_name, email, licence_nr) VALUES ('John', 'Doe', 'john.doe@mentors.com', 'LIC-2024-001')".update.run >>
      sql"INSERT INTO mentors (name, last_name, email, licence_nr) VALUES ('Jane', 'Williams', 'jane.williams@mentors.com', 'LIC-2024-002')".update.run >>
      // Seed pupils
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id) VALUES ('Alice', 'Smith', 'alice@school.com', 1, '2023-09-01', 1)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id) VALUES ('Bob', 'Johnson', 'bob@school.com', 1, '2023-09-01', 1)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, mentor_id) VALUES ('Charlie', 'Brown', 'charlie@school.com', 2, '2024-01-15', 2)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined, date_quit, mentor_id) VALUES ('Diana', 'Prince', 'diana@school.com', 2, '2023-09-01', '2024-06-30', 2)".update.run >>
      sql"INSERT INTO pupils (name, last_name, email, school_id, date_joined) VALUES ('Eve', 'Adams', 'eve@school.com', 3, '2024-02-01')".update.run >>
      // Visits table
      sql"""CREATE TABLE IF NOT EXISTS visits (
        id SERIAL PRIMARY KEY,
        pupil_id INT NOT NULL REFERENCES pupils(id),
        date DATE NOT NULL,
        entered_at TIMESTAMP,
        left_at TIMESTAMP
      )""".update.run >>
      // Seed visits
      sql"INSERT INTO visits (pupil_id, date, entered_at, left_at) VALUES (1, '2024-12-01', '2024-12-01 08:30:00', '2024-12-01 15:00:00')".update.run >>
      sql"INSERT INTO visits (pupil_id, date, entered_at, left_at) VALUES (1, '2024-12-02', '2024-12-02 08:15:00', '2024-12-02 14:45:00')".update.run >>
      sql"INSERT INTO visits (pupil_id, date, entered_at, left_at) VALUES (1, '2024-12-03', '2024-12-03 08:45:00', NULL)".update.run >>
      sql"INSERT INTO visits (pupil_id, date, entered_at, left_at) VALUES (2, '2024-12-01', '2024-12-01 09:00:00', '2024-12-01 15:30:00')".update.run >>
      sql"INSERT INTO visits (pupil_id, date, entered_at) VALUES (2, '2024-12-02', '2024-12-02 08:00:00')".update.run >>
      sql"INSERT INTO visits (pupil_id, date, left_at) VALUES (3, '2024-12-01', '2024-12-01 14:00:00')".update.run
    ).transact(xa).void
}
