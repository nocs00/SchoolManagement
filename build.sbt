ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "Something",
    fork := true,
    libraryDependencies ++= Seq(
      "com.github.ghostdogpr" %% "caliban-quick" % "2.9.0",
      "org.tpolecat" %% "doobie-core" % "1.0.0-RC6",
      "org.tpolecat" %% "doobie-hikari" % "1.0.0-RC6",
      "com.h2database" % "h2" % "2.2.224",
      "dev.zio" %% "zio-interop-cats" % "23.1.0.3"
    )
  )
