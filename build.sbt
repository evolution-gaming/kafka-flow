import Dependencies.*

ThisBuild / versionScheme := Some("early-semver")
ThisBuild / evictionErrorLevel := Level.Warn
ThisBuild / versionPolicyIntention := Compatibility.BinaryCompatible

ThisBuild / versionPolicyIgnored ++= Seq(
  // add libraries here that are known to be binary compatible
  // Guava versions carry a `-jre` qualifier, so even a patch bump looks like a pre-release change to early-semver.
  // It comes transitively from `scassandra`, which pins it, and is not a part of the API of kafka-flow.
  "com.google.guava" % "guava",
)

// covers the test-only dependency paths, the published modules declare `Pinned` explicitly
ThisBuild / dependencyOverrides ++= Pinned.all

lazy val Scala3Version = "3.3.9"
lazy val Scala2Version = "2.13.18"

lazy val commonSettings = Seq(
  organization := "com.evolutiongaming",
  homepage := Some(uri("https://github.com/evolution-gaming/kafka-flow")),
  startYear := Some(2019),
  organizationName := "Evolution Gaming",
  organizationHomepage := Some(uri("https://evolution.com/")),
  publishTo := Some(Resolver.evolutionReleases),
  crossScalaVersions := Seq(Scala2Version, Scala3Version),
  scalaVersion := crossScalaVersions.value.head,
  licenses := Seq(("MIT", uri("https://opensource.org/licenses/MIT"))),
  testFrameworks += new TestFramework("munit.Framework"),
  testOptions += Tests.Argument(new TestFramework("munit.Framework"), "+l"),
  libraryDependencySchemes ++= Seq(
    "org.scala-lang.modules" %% "scala-java8-compat" % "always"
  ),
  libraryDependencies ++= crossSettings(
    scalaVersion.value,
    if3 = Nil,
    if2 = List(compilerPlugin(("org.typelevel" %% "kind-projector" % "0.13.4").cross(CrossVersion.full))),
  ),
  scalacOptions ++= crossSettings(
    scalaVersion.value,
    if3 = List(
      "-Ykind-projector",
      "-language:implicitConversions",
      "-explain",
      "-deprecation",

      // wait for something similar to: https://github.com/scala/scala3/pull/27028
      "-Wconf:msg=Skipping coverage instrumentation:i",
    ),
    if2 = List(
      "-Xsource:3",
    )
  ),
)

def crossSettings[T](scalaVersion: String, if3: List[T], if2: List[T]) =
  CrossVersion.partialVersion(scalaVersion) match {
    case Some((3, _))       => if3
    case Some((2, 12 | 13)) => if2
    case _                  => Nil
  }

lazy val root = rootProject
  .aggregate(
    core,
    `core-it-tests`,
    `persistence-cassandra`,
    `persistence-cassandra-it-tests`,
    `persistence-cassandra-v4`,
    `persistence-cassandra-v4-it-tests`,
    `persistence-kafka`,
    `persistence-kafka-it-tests`,
    metrics,
    journal,
  )
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-root",
    publish / skip := true,
    crossScalaVersions := Nil,
    scalaVersion := Scala2Version,
  )

lazy val core = (project in file("core"))
  .settings(commonSettings)
  .settings(
    name := "kafka-flow",
    libraryDependencies ++= Seq(
      Cats.core,
      Cats.mtl,
      Cats.effect,
      Cats.effectTestkit % Test,
      Monocle.`macro`    % Test,
      Monocle.core       % Test,
      catsHelper,
      scache,
      skafka,
      sstream,
      random,
      retry,
      Scodec.bits,
      Pinned.lz4,
      Testing.munit % Test,
    ),
    libraryDependencies ++= crossSettings(
      scalaVersion.value,
      if3 = List(Scodec.coreScala3),
      if2 = List(Scodec.coreScala213)
    ),
  )

lazy val `core-it-tests` = (project in file("core-it-tests"))
  .dependsOn(core)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-core-it-tests",
    libraryDependencies ++= Seq(
      Testing.munit                % Test,
      Testing.Testcontainers.kafka % Test,
      Testing.Testcontainers.munit % Test,
    ),
    Test / fork := true,
    publish / skip := true,
  )

lazy val metrics = (project in file("metrics"))
  .dependsOn(core)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-metrics",
    // MonadThrow in the database metrics breaks binary compatibility. TODO remove after the next major release
    versionPolicyIntention := Compatibility.None,
    libraryDependencies ++= Seq(
      smetrics,
      Testing.munit % Test,
    ),
  )

lazy val `persistence-cassandra` = (project in file("persistence-cassandra"))
  .dependsOn(core)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-persistence-cassandra",
    libraryDependencies ++= Seq(
      scassandra,
      cassandraSync,
    ),
    libraryDependencies ++= crossSettings(
      scalaVersion.value,
      if3 = List(PureConfig.GenericScala3),
      if2 = Nil,
    ),
  )

lazy val `persistence-cassandra-it-tests` = (project in file("persistence-cassandra-it-tests"))
  .dependsOn(`persistence-cassandra`)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-persistence-cassandra-it-tests",
    libraryDependencies ++= Seq(
      Testing.munit                    % Test,
      Testing.Testcontainers.cassandra % Test,
      Testing.Testcontainers.munit     % Test
    ),
    Test / fork := true,
    // Cassandra container is shared between tests, and schema changes can't be applied in parallel
    Test / testForkedParallel := false,
    publish / skip := true,
  )

lazy val `persistence-cassandra-v4` = (project in file("persistence-cassandra-v4"))
  .dependsOn(core)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-persistence-cassandra-v4",
    // a new module, there is no previous release to check the compatibility against. TODO remove after the first release
    versionPolicyPreviousVersions := Seq.empty,
    libraryDependencies ++= Seq(
      scassandraV4,
      cassandraSyncV4,
    ),
    // unlike `scassandra`, `scassandra-v4` does not bring `pureconfig-generic` transitively
    libraryDependencies ++= crossSettings(
      scalaVersion.value,
      if3 = List(PureConfig.GenericScala3),
      if2 = List(PureConfig.Generic),
    ),
    libraryDependencies ++= Pinned.jackson,
  )

lazy val `persistence-cassandra-v4-it-tests` = (project in file("persistence-cassandra-v4-it-tests"))
  .dependsOn(`persistence-cassandra-v4`)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-persistence-cassandra-v4-it-tests",
    libraryDependencies ++= Seq(
      Testing.munit                    % Test,
      Testing.Testcontainers.cassandra % Test,
      Testing.Testcontainers.munit     % Test
    ),
    Test / fork := true,
    // Cassandra container is shared between tests, and schema changes can't be applied in parallel
    Test / testForkedParallel := false,
    publish / skip := true,
  )

lazy val `persistence-kafka` = (project in file("persistence-kafka"))
  .dependsOn(core, metrics)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-persistence-kafka",
    libraryDependencies ++= Seq(
      Cats.effectTestkit % Test,
      Testing.munit      % Test,
    ),
  )

lazy val `persistence-kafka-it-tests` = (project in file("persistence-kafka-it-tests"))
  .dependsOn(`persistence-kafka`)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-persistence-kafka-it-tests",
    libraryDependencies ++= Seq(
      catsHelperLogback            % Test,
      playJsonJsoniter             % Test,
      Testing.munit                % Test,
      Testing.Testcontainers.kafka % Test,
      Testing.Testcontainers.munit % Test,
    ),
    Test / fork := true,
    publish / skip := true,
  )

lazy val journal = (project in file("kafka-journal"))
  .dependsOn(core)
  .settings(commonSettings)
  .settings(
    name := "kafka-flow-kafka-journal",
    // `kafka-journal` 11.3.0 raises `jackson-module-scala` from 2.22.4 to 2.23.0, which Jackson's versioning scheme
    // treats as a breaking change. TODO remove after the next release
    versionPolicyIntention := Compatibility.None,
    libraryDependencies ++= Seq(
      KafkaJournal.journal,
      Testing.munit % Test,
    ),
    libraryDependencies ++= Pinned.jackson,
  )

lazy val docs = (project in file("kafka-flow-docs"))
  // depends on one Cassandra module only, both define `com.evolution.kafka.flow.cassandra.CassandraModule`
  .dependsOn(core, `persistence-cassandra-v4`, `persistence-kafka`, metrics)
  .settings(commonSettings)
  .enablePlugins(MdocPlugin, DocusaurusPlugin)
  .settings(
    scalacOptions -= "-Xfatal-warnings",
    // docusaurus needs a stable output path without the scala version
    mdocOut := (rootOutputDirectory.value / "mdoc").toFile,
    cleanFiles += mdocOut.value,
    // compiles the migration example of `persistence.md`, the module itself does not depend on it
    libraryDependencies += "com.evolution" %% "scassandra-v4-compat" % scassandraV4.revision,
  )

addCommandAlias("check", "all scalafmtCheckRepo versionPolicyCheck")
addCommandAlias("fmt", "scalafmtRepo")
addCommandAlias("build", "all compile testFull")
