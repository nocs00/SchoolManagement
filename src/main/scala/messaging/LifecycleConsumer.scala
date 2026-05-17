package messaging

import repo._
import zio._
import zio.kafka.consumer._
import zio.kafka.serde._

import java.time.{LocalDate, LocalDateTime}
import java.util.regex.Pattern

object LifecycleConsumer {

  private def parseField(json: String, field: String): Option[String] = {
    val p = Pattern.compile("\"" + field + "\"\\s*:\\s*\"?([^\",}]+)\"?")
    val m = p.matcher(json)
    if (m.find()) Some(m.group(1)) else None
  }

  private def parseEventTs(json: String): LocalDateTime =
    parseField(json, "eventTs")
      .flatMap(s => scala.util.Try(LocalDateTime.parse(s.replace(" ", "T"))).toOption)
      .getOrElse(LocalDateTime.now())

  def consumeSchools(schoolRepo: SchoolRepo, stats: LifecycleStats): RIO[Consumer, Unit] =
    Consumer
      .plainStream(Subscription.topics(Topics.schools), Serde.string, Serde.string)
      .mapZIO { record =>
        val action = parseField(record.value, "action")
        action match {
          case Some("CREATED") =>
            val name = parseField(record.value, "name").getOrElse("Unknown")
            val email = parseField(record.value, "email").getOrElse("unknown@edu.com")
            val code = parseField(record.value, "code").getOrElse("UNK-000")
            val ts = parseEventTs(record.value)
            schoolRepo.create(name, email, code, ts).unit <* ZIO.succeed(stats.schoolsCreated.incrementAndGet())
          case Some("CLOSED") | Some("PAUSED") =>
            val schoolId = parseField(record.value, "schoolId").flatMap(_.toIntOption)
            ZIO.foreachDiscard(schoolId)(id => schoolRepo.close(id)) <*
              ZIO.succeed(stats.schoolsClosed.incrementAndGet())
          case _ => ZIO.unit
        }
      }
      .runDrain
      .tapError(e => ZIO.logError(s"[SchoolConsumer] Error: ${e.getMessage}"))

  def consumeMentors(mentorRepo: MentorRepo, stats: LifecycleStats): RIO[Consumer, Unit] =
    Consumer
      .plainStream(Subscription.topics(Topics.mentors), Serde.string, Serde.string)
      .mapZIO { record =>
        val action = parseField(record.value, "action")
        action match {
          case Some("CREATED") =>
            val name = parseField(record.value, "name").getOrElse("Unknown")
            val lastName = parseField(record.value, "lastName").getOrElse("Unknown")
            val email = parseField(record.value, "email").getOrElse("unknown@mentors.com")
            val licenceNr = parseField(record.value, "licenceNr").getOrElse("LIC-0000")
            val schoolId = parseField(record.value, "schoolId").flatMap(_.toIntOption).getOrElse(1)
            val ts = parseEventTs(record.value)
            mentorRepo.create(name, lastName, email, licenceNr, schoolId, ts).unit <* ZIO.succeed(stats.mentorsCreated.incrementAndGet())
          case Some("QUIT") =>
            val mentorId = parseField(record.value, "mentorId").flatMap(_.toIntOption)
            ZIO.foreachDiscard(mentorId)(id => mentorRepo.quit(id)) <*
              ZIO.succeed(stats.mentorsQuit.incrementAndGet())
          case _ => ZIO.unit
        }
      }
      .runDrain
      .tapError(e => ZIO.logError(s"[MentorConsumer] Error: ${e.getMessage}"))

  def consumePupils(pupilRepo: PupilRepo, stats: LifecycleStats): RIO[Consumer, Unit] =
    Consumer
      .plainStream(Subscription.topics(Topics.pupils), Serde.string, Serde.string)
      .mapZIO { record =>
        val action = parseField(record.value, "action")
        action match {
          case Some("CREATED") =>
            val name = parseField(record.value, "name").getOrElse("Unknown")
            val lastName = parseField(record.value, "lastName").getOrElse("Unknown")
            val email = parseField(record.value, "email").getOrElse("unknown@school.com")
            val schoolId = parseField(record.value, "schoolId").flatMap(_.toIntOption).getOrElse(1)
            val mentorId = parseField(record.value, "mentorId").flatMap(_.toIntOption)
            val ts = parseEventTs(record.value)
            pupilRepo.create(name, lastName, email, schoolId, LocalDate.now(), mentorId, ts).unit <* ZIO.succeed(stats.pupilsCreated.incrementAndGet())
          case Some("QUIT") =>
            val pupilId = parseField(record.value, "pupilId").flatMap(_.toIntOption)
            ZIO.foreachDiscard(pupilId)(id =>
              pupilRepo.update(id, None, None, None, None, Some(LocalDateTime.now()), None).unit
            ) <* ZIO.succeed(stats.pupilsQuit.incrementAndGet())
          case Some("CHANGED_SCHOOL") =>
            val pupilId = parseField(record.value, "pupilId").flatMap(_.toIntOption)
            val schoolId = parseField(record.value, "schoolId").flatMap(_.toIntOption)
            ZIO.foreachDiscard(pupilId)(id =>
              pupilRepo.update(id, None, None, None, schoolId, None, None).unit
            )
          case Some("CHANGED_MENTOR") =>
            val pupilId = parseField(record.value, "pupilId").flatMap(_.toIntOption)
            val mentorId = parseField(record.value, "mentorId").flatMap(_.toIntOption)
            ZIO.foreachDiscard(pupilId)(id =>
              pupilRepo.update(id, None, None, None, None, None, mentorId).unit
            )
          case _ => ZIO.unit
        }
      }
      .runDrain
      .tapError(e => ZIO.logError(s"[PupilConsumer] Error: ${e.getMessage}"))
}
