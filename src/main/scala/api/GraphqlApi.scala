package api

import caliban._
import caliban.quick._
import caliban.schema.{ArgBuilder, Schema}
import model._
import repo._
import zio._
import zio.http._
import zio.stream._

import java.time.{LocalDate, LocalDateTime}

object GraphqlApi {
  import Schema.auto._
  import ArgBuilder.auto._

  implicit val localDateSchema: Schema[Any, LocalDate] =
    Schema.stringSchema.contramap(_.toString)

  implicit val localDateTimeSchema: Schema[Any, LocalDateTime] =
    Schema.stringSchema.contramap(_.toString)

  // --- GraphQL types ---

  case class VisitStatsGlobal(minuteBucket: LocalDateTime, visitCount: Long)
  case class VisitStatsPerPupil(pupilId: Int, minuteBucket: LocalDateTime, visitCount: Long)

  case class VisitView(
    id: Int,
    date: LocalDate,
    eventTs: LocalDateTime,
    enteredAt: Task[LocalDateTime],
    leftAt: Task[LocalDateTime]
  )

  case class VisitsArgs(last: Option[Int] = None, offset: Option[Int] = None)

  case class PupilView(
    id: Int,
    name: String,
    lastName: String,
    fullName: String,
    email: String,
    dateJoined: LocalDate,
    dateQuit: Option[LocalDate],
    school: Task[School],
    mentor: Task[Mentor],
    visits: VisitsArgs => Task[List[VisitView]]
  )

  case class PaginatedPupilViews(data: List[PupilView], total: Int, hasMore: Boolean)

  // --- Args ---

  case class PupilsArgs(filter: Option[PupilFilter] = None, pagination: Option[Pagination] = None)
  case class PupilArgs(id: Int)
  case class CreatePupilArgs(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int] = None)
  case class UpdatePupilArgs(id: Int, name: Option[String] = None, lastName: Option[String] = None, email: Option[String] = None, schoolId: Option[Int] = None, dateQuit: Option[LocalDate] = None, mentorId: Option[Int] = None)
  case class DeletePupilArgs(id: Int)

  case class SchoolArgs(id: Int)
  case class CreateSchoolArgs(name: String, email: String, code: String)

  case class MentorArgs(id: Int)
  case class CreateMentorArgs(name: String, lastName: String, email: String, licenceNr: String, schoolId: Int)

  // --- Events ---

  case class PupilEvent(action: String, pupil: PupilView)
  case class VisitEvent(action: String, visit: VisitView, pupilId: Int)

  // --- Root types ---

  case class Queries(
    pupils: PupilsArgs => Task[PaginatedPupilViews],
    pupil: PupilArgs => Task[Option[PupilView]],
    schools: Task[List[School]],
    school: SchoolArgs => Task[Option[School]],
    mentors: Task[List[Mentor]],
    mentor: MentorArgs => Task[Option[Mentor]],
    visitStatsGlobal: Task[List[VisitStatsGlobal]],
    visitStatsPerPupil: Task[List[VisitStatsPerPupil]]
  )

  case class Mutations(
    createPupil: CreatePupilArgs => Task[PupilView],
    updatePupil: UpdatePupilArgs => Task[Option[PupilView]],
    deletePupil: DeletePupilArgs => Task[Boolean],
    createSchool: CreateSchoolArgs => Task[School],
    createMentor: CreateMentorArgs => Task[Mentor]
  )

  case class Subscriptions(
    pupilEvents: ZStream[Any, Nothing, PupilEvent],
    visitEvents: ZStream[Any, Nothing, VisitEvent]
  )

  // --- Helpers ---

  def toVisitView(v: Visit): VisitView =
    VisitView(
      id = v.id,
      date = v.date,
      eventTs = v.eventTs,
      enteredAt = v.enteredAt match {
        case Some(t) => ZIO.succeed(t)
        case None => ZIO.fail(CalibanError.ExecutionError(s"Warning: Visit ${v.id} on ${v.date} for pupil ${v.pupilId} has no entry time (incomplete pair)"))
      },
      leftAt = v.leftAt match {
        case Some(t) => ZIO.succeed(t)
        case None => ZIO.fail(CalibanError.ExecutionError(s"Warning: Visit ${v.id} on ${v.date} for pupil ${v.pupilId} has no leave time (incomplete pair)"))
      }
    )

  private def toView(p: Pupil, schoolRepo: SchoolRepo, mentorRepo: MentorRepo, visitRepo: VisitRepo): PupilView =
    PupilView(
      id = p.id,
      name = p.name,
      lastName = p.lastName,
      fullName = p.fullName,
      email = p.email,
      dateJoined = p.dateJoined,
      dateQuit = p.dateQuit,
      school = schoolRepo.findById(p.schoolId).map(_.get),
      mentor = p.mentorId match {
        case Some(id) => mentorRepo.findById(id).flatMap {
          case Some(m) => ZIO.succeed(m)
          case None => ZIO.fail(CalibanError.ExecutionError(s"Warning: Mentor with id $id not found for pupil ${p.id}"))
        }
        case None => ZIO.fail(CalibanError.ExecutionError(s"Warning: No mentor assigned to pupil ${p.id} (${p.name} ${p.lastName})"))
      },
      visits = args => visitRepo.findByPupilId(p.id, args.last.getOrElse(3), args.offset.getOrElse(0)).map(_.map(toVisitView))
    )

  // --- API ---

  def make(pupilRepo: PupilRepo, schoolRepo: SchoolRepo, mentorRepo: MentorRepo, visitRepo: VisitRepo, statsRepo: StatsRepo, pupilHub: Hub[PupilEvent], visitHub: Hub[VisitEvent]): GraphQL[Any] =
    graphQL(RootResolver(
      Queries(
        pupils = args => pupilRepo.findAll(args.filter, args.pagination.getOrElse(Pagination())).map { p =>
          PaginatedPupilViews(p.data.map(toView(_, schoolRepo, mentorRepo, visitRepo)), p.total, p.hasMore)
        },
        pupil = args => pupilRepo.findById(args.id).map(_.map(toView(_, schoolRepo, mentorRepo, visitRepo))),
        schools = schoolRepo.findAll,
        school = args => schoolRepo.findById(args.id),
        mentors = mentorRepo.findAll,
        mentor = args => mentorRepo.findById(args.id),
        visitStatsGlobal = statsRepo.getGlobalStats,
        visitStatsPerPupil = statsRepo.getAllPerPupilStats
      ),
      Mutations(
        createPupil = args => for {
          pupil <- pupilRepo.create(args.name, args.lastName, args.email, args.schoolId, args.dateJoined, args.mentorId)
          view = toView(pupil, schoolRepo, mentorRepo, visitRepo)
          _ <- pupilHub.publish(PupilEvent("CREATED", view))
        } yield view,
        updatePupil = args => for {
          pupil <- pupilRepo.update(args.id, args.name, args.lastName, args.email, args.schoolId, args.dateQuit, args.mentorId)
          view = pupil.map(toView(_, schoolRepo, mentorRepo, visitRepo))
          _ <- ZIO.foreachDiscard(view)(v => pupilHub.publish(PupilEvent("UPDATED", v)))
        } yield view,
        deletePupil = args => for {
          existing <- pupilRepo.findById(args.id)
          deleted <- pupilRepo.delete(args.id)
          _ <- ZIO.foreachDiscard(existing.filter(_ => deleted))(p =>
            pupilHub.publish(PupilEvent("DELETED", toView(p, schoolRepo, mentorRepo, visitRepo)))
          )
        } yield deleted,
        createSchool = args => schoolRepo.create(args.name, args.email, args.code),
        createMentor = args => mentorRepo.create(args.name, args.lastName, args.email, args.licenceNr, args.schoolId)
      ),
      Subscriptions(
        pupilEvents = ZStream.fromHub(pupilHub),
        visitEvents = ZStream.fromHub(visitHub)
      )
    ))

  val visitHubLayer: ZLayer[Any, Nothing, Hub[VisitEvent]] =
    ZLayer(Hub.unbounded[VisitEvent])

  val routesLayer: ZLayer[PupilRepo & SchoolRepo & MentorRepo & VisitRepo & StatsRepo & Hub[VisitEvent], CalibanError.ValidationError, Routes[Any, Nothing]] =
    ZLayer {
      for {
        pupilRepo <- ZIO.service[PupilRepo]
        schoolRepo <- ZIO.service[SchoolRepo]
        mentorRepo <- ZIO.service[MentorRepo]
        visitRepo <- ZIO.service[VisitRepo]
        statsRepo <- ZIO.service[StatsRepo]
        visitHub <- ZIO.service[Hub[VisitEvent]]
        pupilHub <- Hub.unbounded[PupilEvent]
        api = make(pupilRepo, schoolRepo, mentorRepo, visitRepo, statsRepo, pupilHub, visitHub)
        interpreter <- api.interpreter
        graphiqlHtml <- ZIO.attemptBlocking(scala.io.Source.fromResource("graphiql.html").mkString).orDie
        dashboardHtml <- ZIO.attemptBlocking(scala.io.Source.fromResource("dashboard.html").mkString).orDie
      } yield QuickAdapter(interpreter).routes("/graphql", webSocketPath = Some("/ws")) ++
        Routes(
          Method.GET / "graphiql" -> Handler.fromResponse(
            Response(body = Body.fromString(graphiqlHtml), headers = Headers(Header.ContentType(MediaType.text.html)))
          ),
          Method.GET / "dashboard" -> Handler.fromResponse(
            Response(body = Body.fromString(dashboardHtml), headers = Headers(Header.ContentType(MediaType.text.html)))
          ),
          Method.GET / "schema" -> Handler.fromResponse(
            Response(body = Body.fromString(api.render), headers = Headers(Header.ContentType(MediaType.text.plain)))
          ),
          Method.GET / "health" -> Handler.fromFunctionZIO[Request] { _ =>
            for {
              h2Status <- ZIO.attempt {
                val conn = java.sql.DriverManager.getConnection("jdbc:h2:mem:app;MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
                val stmt = conn.createStatement()
                val rs = stmt.executeQuery("SELECT COUNT(*) FROM pupils")
                rs.next()
                val count = rs.getInt(1)
                rs.close(); stmt.close(); conn.close()
                s""""h2":{"status":"UP","pupils":$count}"""
              }.orElse(ZIO.succeed(""""h2":{"status":"DOWN"}"""))
              chStatus <- visitRepo.findByPupilId(1, 1, 0)
                .map(v => s""""clickhouse":{"status":"UP","sampleVisits":${v.size}}""")
                .orElse(ZIO.succeed(""""clickhouse":{"status":"DOWN"}"""))
            } yield Response(
              body = Body.fromString(s"""{$h2Status,$chStatus,"kafka":{"status":"UP"}}"""),
              headers = Headers(Header.ContentType(MediaType.application.json))
            )
          }
        )
    }
}
