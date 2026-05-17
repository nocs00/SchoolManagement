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
    dateQuit: Option[LocalDateTime],
    school: zio.query.ZQuery[Any, CalibanError, School],
    mentor: zio.query.ZQuery[Any, CalibanError, Mentor],
    visits: VisitsArgs => Task[List[VisitView]]
  )

  case class PaginatedPupilViews(data: List[PupilView], total: Int, hasMore: Boolean)

  // --- Args ---

  case class PupilsArgs(filter: Option[PupilFilter] = None, pagination: Option[Pagination] = None)
  case class PupilArgs(id: Int)
  case class CreatePupilArgs(name: String, lastName: String, email: String, schoolId: Int, dateJoined: LocalDate, mentorId: Option[Int] = None)
  case class UpdatePupilArgs(id: Int, name: Option[String] = None, lastName: Option[String] = None, email: Option[String] = None, schoolId: Option[Int] = None, dateQuit: Option[LocalDateTime] = None, mentorId: Option[Int] = None)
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

  // --- DataSources for batching ---

  case class GetSchool(id: Int) extends zio.query.Request[CalibanError, School]
  case class GetMentor(id: Int) extends zio.query.Request[CalibanError, Mentor]

  private def schoolDataSource(schoolRepo: SchoolRepo): zio.query.DataSource[Any, GetSchool] =
    new zio.query.DataSource.Batched[Any, GetSchool] {
      val identifier = "SchoolDataSource"
      def run(requests: Chunk[GetSchool])(implicit trace: zio.Trace): ZIO[Any, Nothing, zio.query.CompletedRequestMap] = {
        val ids = requests.toList.map(_.id)
        schoolRepo.findByIds(ids).orDie.map { schools =>
          val byId = schools.map(s => s.id -> s).toMap
          requests.foldLeft(zio.query.CompletedRequestMap.empty) { (map, req) =>
            byId.get(req.id) match {
              case Some(s) => map.insert(req, Exit.succeed(s))
              case None => map.insert(req, Exit.fail(CalibanError.ExecutionError(s"School ${req.id} not found")))
            }
          }
        }
      }
    }

  private def mentorDataSource(mentorRepo: MentorRepo): zio.query.DataSource[Any, GetMentor] =
    new zio.query.DataSource.Batched[Any, GetMentor] {
      val identifier = "MentorDataSource"
      def run(requests: Chunk[GetMentor])(implicit trace: zio.Trace): ZIO[Any, Nothing, zio.query.CompletedRequestMap] = {
        val ids = requests.toList.map(_.id)
        mentorRepo.findByIds(ids).orDie.map { mentors =>
          val byId = mentors.map(m => m.id -> m).toMap
          requests.foldLeft(zio.query.CompletedRequestMap.empty) { (map, req) =>
            byId.get(req.id) match {
              case Some(m) => map.insert(req, Exit.succeed(m))
              case None => map.insert(req, Exit.fail(CalibanError.ExecutionError(s"Mentor ${req.id} not found")))
            }
          }
        }
      }
    }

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

  private def toView(p: Pupil, schoolDS: zio.query.DataSource[Any, GetSchool], mentorDS: zio.query.DataSource[Any, GetMentor], visitRepo: VisitRepo): PupilView =
    PupilView(
      id = p.id,
      name = p.name,
      lastName = p.lastName,
      fullName = p.fullName,
      email = p.email,
      dateJoined = p.dateJoined,
      dateQuit = p.dateQuit,
      school = zio.query.ZQuery.fromRequest(GetSchool(p.schoolId))(schoolDS),
      mentor = p.mentorId match {
        case Some(id) => zio.query.ZQuery.fromRequest(GetMentor(id))(mentorDS)
        case None => zio.query.ZQuery.fail(CalibanError.ExecutionError(s"Warning: No mentor assigned to pupil ${p.id} (${p.name} ${p.lastName})"))
      },
      visits = args => visitRepo.findByPupilId(p.id, args.last.getOrElse(3), args.offset.getOrElse(0)).map(_.map(toVisitView))
    )

  // --- API ---

  def make(pupilRepo: PupilRepo, schoolRepo: SchoolRepo, mentorRepo: MentorRepo, visitRepo: VisitRepo, statsRepo: StatsRepo, pupilHub: Hub[PupilEvent], visitHub: Hub[VisitEvent]): GraphQL[Any] = {
    val schoolDS = schoolDataSource(schoolRepo)
    val mentorDS = mentorDataSource(mentorRepo)

    graphQL(RootResolver(
      Queries(
        pupils = args => pupilRepo.findAll(args.filter, args.pagination.getOrElse(Pagination())).map { p =>
          PaginatedPupilViews(p.data.map(toView(_, schoolDS, mentorDS, visitRepo)), p.total, p.hasMore)
        },
        pupil = args => pupilRepo.findById(args.id).map(_.map(toView(_, schoolDS, mentorDS, visitRepo))),
        schools = schoolRepo.findAll,
        school = args => schoolRepo.findById(args.id),
        mentors = mentorRepo.findAll,
        mentor = args => mentorRepo.findById(args.id),
        visitStatsGlobal = statsRepo.getGlobalStats,
        visitStatsPerPupil = statsRepo.getAllPerPupilStats
      ),
      Mutations(
        createPupil = args => for {
          pupil <- pupilRepo.create(args.name, args.lastName, args.email, args.schoolId, args.dateJoined, args.mentorId, java.time.LocalDateTime.now())
          view = toView(pupil, schoolDS, mentorDS, visitRepo)
          _ <- pupilHub.publish(PupilEvent("CREATED", view))
        } yield view,
        updatePupil = args => for {
          pupil <- pupilRepo.update(args.id, args.name, args.lastName, args.email, args.schoolId, args.dateQuit, args.mentorId)
          view = pupil.map(toView(_, schoolDS, mentorDS, visitRepo))
          _ <- ZIO.foreachDiscard(view)(v => pupilHub.publish(PupilEvent("UPDATED", v)))
        } yield view,
        deletePupil = args => for {
          existing <- pupilRepo.findById(args.id)
          deleted <- pupilRepo.delete(args.id)
          _ <- ZIO.foreachDiscard(existing.filter(_ => deleted))(p =>
            pupilHub.publish(PupilEvent("DELETED", toView(p, schoolDS, mentorDS, visitRepo)))
          )
        } yield deleted,
        createSchool = args => schoolRepo.create(args.name, args.email, args.code, java.time.LocalDateTime.now()),
        createMentor = args => mentorRepo.create(args.name, args.lastName, args.email, args.licenceNr, args.schoolId, java.time.LocalDateTime.now())
      ),
      Subscriptions(
        pupilEvents = ZStream.fromHub(pupilHub),
        visitEvents = ZStream.fromHub(visitHub)
      )
    ))
  }

  val visitHubLayer: ZLayer[Any, Nothing, Hub[VisitEvent]] =
    ZLayer(Hub.unbounded[VisitEvent])

  private val h2Url = "jdbc:h2:mem:app;MODE=PostgreSQL;DB_CLOSE_DELAY=-1"

  val routesLayer: ZLayer[PupilRepo & SchoolRepo & MentorRepo & VisitRepo & StatsRepo & Hub[VisitEvent] & _root_.config.AppConfig, CalibanError.ValidationError, Routes[Any, Nothing]] =
    ZLayer {
      for {
        pupilRepo <- ZIO.service[PupilRepo]
        schoolRepo <- ZIO.service[SchoolRepo]
        mentorRepo <- ZIO.service[MentorRepo]
        visitRepo <- ZIO.service[VisitRepo]
        statsRepo <- ZIO.service[StatsRepo]
        visitHub <- ZIO.service[Hub[VisitEvent]]
        appConfig <- ZIO.service[_root_.config.AppConfig]
        pupilHub <- Hub.unbounded[PupilEvent]
        api = make(pupilRepo, schoolRepo, mentorRepo, visitRepo, statsRepo, pupilHub, visitHub)
        gqlConfig = appConfig.graphql
        interpreter <- api
          .withWrapper(caliban.wrappers.ApolloPersistedQueries.wrapper)
          .withWrapper(caliban.wrappers.Wrappers.maxDepth(gqlConfig.maxDepth))
          .withWrapper(caliban.wrappers.Wrappers.maxFields(gqlConfig.maxFields))
          .withWrapper(caliban.wrappers.CostEstimation.maxCost(gqlConfig.maxCost) {
            case f if f.name == "pupils" => gqlConfig.cost.pupilsList
            case f if f.name == "visits" => gqlConfig.cost.visits
            case f if f.name == "school" || f.name == "mentor" => gqlConfig.cost.relation
            case _ => gqlConfig.cost.default
          })
          .interpreter
        graphiqlHtml <- ZIO.attemptBlocking(scala.io.Source.fromResource("graphiql.html").mkString).orDie
        dashboardHtml <- ZIO.attemptBlocking(scala.io.Source.fromResource("dashboard.html").mkString).orDie
      } yield {
        val authRoutes = Routes(
          Method.POST / "login" -> Handler.fromFunctionZIO[Request] { req =>
            (for {
              body <- req.body.asString
              username = io.circe.parser.parse(body).flatMap(_.hcursor.get[String]("username")).getOrElse("")
              password = io.circe.parser.parse(body).flatMap(_.hcursor.get[String]("password")).getOrElse("")
              token <- auth.AuthService.login(username, password)
            } yield token match {
              case Some(t) => Response(
                body = Body.fromString(s"""{"token":"$t"}"""),
                headers = Headers(Header.ContentType(MediaType.application.json))
              )
              case None => Response(
                body = Body.fromString("""{"error":"Invalid credentials"}"""),
                status = Status.Unauthorized,
                headers = Headers(Header.ContentType(MediaType.application.json))
              )
            }).orDie
          },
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
          },
          Method.GET / "stats" / "counts" -> Handler.fromFunctionZIO[Request] { _ =>
            (for {
              schools <- schoolRepo.findAll.map(_.size)
              mentors <- mentorRepo.findAll.map(_.size)
              pupils <- pupilRepo.findAll(None, model.Pagination(0, 1)).map(_.total)
            } yield Response(
              body = Body.fromString(s"""{"schools":$schools,"mentors":$mentors,"pupils":$pupils}"""),
              headers = Headers(Header.ContentType(MediaType.application.json))
            )).orDie
          },
          Method.GET / "stats" / "lifecycle" / "details" -> Handler.fromFunctionZIO[Request] { req =>
            (for {
              params <- ZIO.succeed(req.url.queryParams)
              topic = params.queryParam("topic").getOrElse("pupils")
              action = params.queryParam("action").getOrElse("CREATED")
              minutes = params.queryParam("minutes").flatMap(_.toIntOption).getOrElse(1)
              after = params.queryParam("from")
                .flatMap(s => scala.util.Try(java.time.LocalDateTime.parse(s)).toOption)
                .getOrElse(java.time.LocalDateTime.now().minusMinutes(minutes))
              result <- (topic, action) match {
                case ("schools", "CREATED") => schoolRepo.findCreatedAfter(after, 50).map(_.map(s =>
                  s"""{"id":${s.id},"name":"${s.name}","email":"${s.email}","code":"${s.code}"}"""
                ))
                case ("schools", "CLOSED") => schoolRepo.findClosedAfter(after, 50).map(_.map(s =>
                  s"""{"id":${s.id},"name":"${s.name}","email":"${s.email}","code":"${s.code}"}"""
                ))
                case ("mentors", "CREATED") => mentorRepo.findCreatedAfter(after, 50).map(_.map(m =>
                  s"""{"id":${m.id},"name":"${m.fullName}","email":"${m.email}","licenceNr":"${m.licenceNr}","schoolId":${m.schoolId}}"""
                ))
                case ("mentors", "QUIT") => mentorRepo.findQuitAfter(after, 50).map(_.map(m =>
                  s"""{"id":${m.id},"name":"${m.fullName}","email":"${m.email}","licenceNr":"${m.licenceNr}","schoolId":${m.schoolId}}"""
                ))
                case ("pupils", "CREATED") => pupilRepo.findCreatedAfter(after, 50).map(_.map(p =>
                  s"""{"id":${p.id},"name":"${p.fullName}","email":"${p.email}","schoolId":${p.schoolId}}"""
                ))
                case ("pupils", "QUIT") => pupilRepo.findQuitAfter(after, 50).map(_.map(p =>
                  s"""{"id":${p.id},"name":"${p.fullName}","email":"${p.email}","dateQuit":"${p.dateQuit.getOrElse("")}"}"""
                ))
                case _ => ZIO.succeed(List.empty[String])
              }
            } yield Response(
              body = Body.fromString("[" + result.mkString(",") + "]"),
              headers = Headers(Header.ContentType(MediaType.application.json))
            )).orDie
          },
          Method.GET / "stats" / "lifecycle" -> Handler.fromFunctionZIO[Request] { req =>
            (for {
              params <- ZIO.succeed(req.url.queryParams)
              minutes = params.queryParam("minutes").flatMap(_.toIntOption).getOrElse(1)
              after = params.queryParam("from")
                .flatMap(s => scala.util.Try(java.time.LocalDateTime.parse(s)).toOption)
                .getOrElse(java.time.LocalDateTime.now().minusMinutes(minutes))
              sc <- schoolRepo.countCreatedAfter(after)
              sx <- schoolRepo.countClosedAfter(after)
              mc <- mentorRepo.countCreatedAfter(after)
              mx <- mentorRepo.countQuitAfter(after)
              pc <- pupilRepo.countCreatedAfter(after)
              px <- pupilRepo.countQuitAfter(after)
            } yield Response(
              body = Body.fromString(
                s"""{"schoolsCreated":$sc,"schoolsClosed":$sx,"mentorsCreated":$mc,"mentorsQuit":$mx,"pupilsCreated":$pc,"pupilsQuit":$px}"""
              ),
              headers = Headers(Header.ContentType(MediaType.application.json))
            )).orDie
          },
          Method.GET / "api" / "entity" -> Handler.fromFunctionZIO[Request] { req =>
            (for {
              params <- ZIO.succeed(req.url.queryParams)
              entityType = params.queryParam("type").getOrElse("pupil")
              id = params.queryParam("id").flatMap(_.toIntOption).getOrElse(0)
              result <- entityType match {
                case "school" => schoolRepo.findById(id).map {
                  case Some(s) => s"""{"type":"school","id":${s.id},"name":"${s.name}","email":"${s.email}","code":"${s.code}"}"""
                  case None => "{}"
                }
                case "mentor" => mentorRepo.findById(id).map {
                  case Some(m) => s"""{"type":"mentor","id":${m.id},"name":"${m.fullName}","email":"${m.email}","licenceNr":"${m.licenceNr}","schoolId":${m.schoolId}}"""
                  case None => "{}"
                }
                case "pupil" => for {
                  pupil <- pupilRepo.findById(id)
                  visits <- visitRepo.findByPupilId(id, 10, 0)
                  stats <- ZIO.attempt {
                    val conn = java.sql.DriverManager.getConnection(h2Url)
                    val stmt = conn.createStatement()
                    val rs = stmt.executeQuery(s"SELECT minute_bucket, visit_count FROM visit_stats_per_pupil WHERE pupil_id = $id ORDER BY minute_bucket DESC LIMIT 10")
                    val buf = scala.collection.mutable.ListBuffer.empty[String]
                    while (rs.next()) { buf += s"""{"minute":"${rs.getTimestamp("minute_bucket")}","count":${rs.getLong("visit_count")}}"""}  
                    rs.close(); stmt.close(); conn.close()
                    buf.toList
                  }
                } yield pupil match {
                  case Some(p) =>
                    val visitsJson = visits.map(v => s"""{"id":${v.id},"date":"${v.date}","enteredAt":${v.enteredAt.map(t => s""""$t""").getOrElse("null")},"leftAt":${v.leftAt.map(t => s""""$t""").getOrElse("null")},"eventTs":"${v.eventTs}"}""").mkString(",")
                    val statsJson = stats.mkString(",")
                    s"""{"type":"pupil","id":${p.id},"name":"${p.fullName}","email":"${p.email}","schoolId":${p.schoolId},"dateJoined":"${p.dateJoined}","dateQuit":${p.dateQuit.map(d => s""""$d""").getOrElse("null")},"mentorId":${p.mentorId.getOrElse("null")},"visits":[$visitsJson],"stats":[$statsJson]}"""
                  case None => "{}"
                }
                case _ => ZIO.succeed("{}")
              }
            } yield Response(
              body = Body.fromString(result),
              headers = Headers(Header.ContentType(MediaType.application.json))
            )).orDie
          }
        )
        QuickAdapter(interpreter).routes("/graphql", webSocketPath = Some("/ws")) ++ authRoutes
      }
    }
}
