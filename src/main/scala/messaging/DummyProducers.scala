package messaging

import org.apache.kafka.clients.producer.ProducerRecord
import zio._
import zio.kafka.producer._
import zio.kafka.serde._

object Topics {
  val visits = "visits"
  val pupils = "pupils"
  val mentors = "mentors"
  val schools = "schools"
}

object DummyProducers {

  private val fmt = java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")
  private def now() = fmt.format(java.time.LocalDateTime.now())

  private def produce(topic: String, key: String, msg: String): RIO[Producer, Unit] =
    Producer.produce(new ProducerRecord(topic, key, msg), Serde.string, Serde.string).unit

  // 5-10 visits per second
  def runVisits: RIO[Producer, Unit] =
    (for {
      delay <- Random.nextIntBetween(100, 200)
      pupilId <- Random.nextIntBetween(1, 6)
      action <- Random.nextBoolean.map(if (_) "ENTER" else "LEAVE")
      _ <- produce(Topics.visits, s"$pupilId", s"""{"pupilId":$pupilId,"action":"$action","eventTs":"${now()}"}""")
      _ <- ZIO.sleep(delay.millis)
    } yield ()).forever

  // 3-6 pupil events per second
  def runPupils: RIO[Producer, Unit] =
    (for {
      delay <- Random.nextIntBetween(166, 333)
      action <- Random.nextIntBetween(0, 5).map {
        case 0 => "CREATED"
        case 1 => "QUIT"
        case 2 => "CHANGED_SCHOOL"
        case 3 => "CHANGED_MENTOR"
        case _ => "CREATED"
      }
      pupilId <- Random.nextIntBetween(1, 6)
      schoolId <- Random.nextIntBetween(1, 4)
      mentorId <- Random.nextIntBetween(1, 3)
      name <- Random.nextIntBetween(0, 5).map(i => List("Frank", "Grace", "Henry", "Ivy", "Jack")(i))
      lastName <- Random.nextIntBetween(0, 5).map(i => List("Miller", "Davis", "Garcia", "Wilson", "Moore")(i))
      msg = action match {
        case "CREATED" => s"""{"action":"CREATED","name":"$name","lastName":"$lastName","email":"${name.toLowerCase}@school.com","schoolId":$schoolId,"mentorId":$mentorId,"eventTs":"${now()}"}"""
        case "QUIT" => s"""{"action":"QUIT","pupilId":$pupilId,"eventTs":"${now()}"}"""
        case "CHANGED_SCHOOL" => s"""{"action":"CHANGED_SCHOOL","pupilId":$pupilId,"schoolId":$schoolId,"eventTs":"${now()}"}"""
        case "CHANGED_MENTOR" => s"""{"action":"CHANGED_MENTOR","pupilId":$pupilId,"mentorId":$mentorId,"eventTs":"${now()}"}"""
        case _ => s"""{"action":"CREATED","name":"$name","lastName":"$lastName","email":"${name.toLowerCase}@school.com","schoolId":$schoolId,"mentorId":$mentorId,"eventTs":"${now()}"}"""
      }
      _ <- produce(Topics.pupils, s"$pupilId", msg)
      _ <- ZIO.sleep(delay.millis)
    } yield ()).forever

  // 1-2.5 mentor events per second
  def runMentors: RIO[Producer, Unit] =
    (for {
      delay <- Random.nextIntBetween(400, 1000)
      action <- Random.nextIntBetween(0, 4).map {
        case 0 => "CREATED"
        case 1 => "QUIT"
        case 2 => "CHANGED_SCHOOL"
        case _ => "CREATED"
      }
      mentorId <- Random.nextIntBetween(1, 3)
      schoolId <- Random.nextIntBetween(1, 4)
      name <- Random.nextIntBetween(0, 4).map(i => List("Sarah", "Mike", "Laura", "Tom")(i))
      lastName <- Random.nextIntBetween(0, 4).map(i => List("Connor", "Ross", "Palmer", "Hardy")(i))
      licNum <- Random.nextIntBetween(100, 999)
      licNr = s"LIC-${java.time.Year.now()}-$licNum"
      msg = action match {
        case "CREATED" => s"""{"action":"CREATED","name":"$name","lastName":"$lastName","email":"${name.toLowerCase}@mentors.com","licenceNr":"LIC-2024-${100 + mentorId}","schoolId":$schoolId,"eventTs":"${now()}"}"""
        case "QUIT" => s"""{"action":"QUIT","mentorId":$mentorId,"eventTs":"${now()}"}"""
        case "CHANGED_SCHOOL" => s"""{"action":"CHANGED_SCHOOL","mentorId":$mentorId,"schoolId":$schoolId,"eventTs":"${now()}"}"""
        case _ => s"""{"action":"CREATED","name":"$name","lastName":"$lastName","email":"${name.toLowerCase}@mentors.com","licenceNr":"LIC-2024-${100 + mentorId}","schoolId":$schoolId,"eventTs":"${now()}"}"""
      }
      _ <- produce(Topics.mentors, s"$mentorId", msg)
      _ <- ZIO.sleep(delay.millis)
    } yield ()).forever

  // 1 school event per minute
  def runSchools: RIO[Producer, Unit] =
    (for {
      action <- Random.nextIntBetween(0, 4).map {
        case 0 => "CREATED"
        case 1 => "CLOSED"
        case 2 => "PAUSED"
        case _ => "CREATED"
      }
      schoolId <- Random.nextIntBetween(1, 4)
      name <- Random.nextIntBetween(0, 4).map(i => List("Riverside Academy", "Hilltop School", "Valley Institute", "Lakeside Prep")(i))
      codeNum <- Random.nextIntBetween(100, 999)
      code = s"${name.take(3).toUpperCase}-$codeNum"
      msg = action match {
        case "CREATED" => s"""{"action":"CREATED","name":"$name","email":"${name.toLowerCase.replace(" ", "")}@edu.com","code":"$code","eventTs":"${now()}"}"""
        case "CLOSED" => s"""{"action":"CLOSED","schoolId":$schoolId,"eventTs":"${now()}"}"""
        case "PAUSED" => s"""{"action":"PAUSED","schoolId":$schoolId,"eventTs":"${now()}"}"""
        case _ => s"""{"action":"CREATED","name":"$name","email":"${name.toLowerCase.replace(" ", "")}@edu.com","code":"$code","eventTs":"${now()}"}"""
      }
      _ <- produce(Topics.schools, s"$schoolId", msg)
      _ <- ZIO.sleep(1.minute)
    } yield ()).forever
}
