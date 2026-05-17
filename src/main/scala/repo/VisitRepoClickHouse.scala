package repo

import model._
import zio._

import java.sql.{Connection, ResultSet}
import java.time.{LocalDate, LocalDateTime}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

class VisitRepoClickHouse(conn: Connection) extends VisitRepo {

  private val idGen = new AtomicLong(java.lang.System.currentTimeMillis())
  private val fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  private def toVisit(rs: ResultSet): Visit = Visit(
    id = rs.getLong("id").toInt,
    pupilId = rs.getInt("pupil_id"),
    date = rs.getDate("date").toLocalDate,
    enteredAt = Option(rs.getTimestamp("entered_at")).map(_.toLocalDateTime),
    leftAt = Option(rs.getTimestamp("left_at")).map(_.toLocalDateTime),
    eventTs = rs.getTimestamp("event_ts").toLocalDateTime
  )

  def findByPupilId(pupilId: Int, limit: Int, offset: Int): Task[List[Visit]] =
    ZIO.attemptBlocking {
      val ps = conn.prepareStatement(
        "SELECT id, pupil_id, date, entered_at, left_at, event_ts FROM visits WHERE pupil_id = ? ORDER BY date DESC, id DESC LIMIT ? OFFSET ?"
      )
      ps.setInt(1, pupilId)
      ps.setInt(2, limit)
      ps.setInt(3, offset)
      val rs = ps.executeQuery()
      val buf = scala.collection.mutable.ListBuffer.empty[Visit]
      while (rs.next()) buf += toVisit(rs)
      rs.close(); ps.close()
      buf.toList
    }

  def enter(pupilId: Int, eventTs: LocalDateTime): Task[Visit] =
    ZIO.attemptBlocking {
      val now = LocalDateTime.now().withNano(0)
      val today = now.toLocalDate
      val id = idGen.incrementAndGet()
      val evTs = eventTs.withNano(0)
      val stmt = conn.createStatement()
      stmt.execute(
        s"INSERT INTO visits (id, pupil_id, date, entered_at, left_at, event_ts) VALUES ($id, $pupilId, '${today}', '${fmt.format(now)}', NULL, '${fmt.format(evTs)}')"
      )
      stmt.close()
      Visit(id.toInt, pupilId, today, Some(now), None, evTs)
    }

  def leave(pupilId: Int, eventTs: LocalDateTime): Task[Visit] =
    ZIO.attemptBlocking {
      val now = LocalDateTime.now().withNano(0)
      val today = now.toLocalDate
      val id = idGen.incrementAndGet()
      val evTs = eventTs.withNano(0)
      val stmt = conn.createStatement()
      stmt.execute(
        s"INSERT INTO visits (id, pupil_id, date, entered_at, left_at, event_ts) VALUES ($id, $pupilId, '${today}', NULL, '${fmt.format(now)}', '${fmt.format(evTs)}')"
      )
      stmt.close()
      Visit(id.toInt, pupilId, today, None, Some(now), evTs)
    }
}

object VisitRepoClickHouse {
  val layer: ZLayer[Connection, Nothing, VisitRepo] =
    ZLayer.fromFunction(new VisitRepoClickHouse(_))
}
