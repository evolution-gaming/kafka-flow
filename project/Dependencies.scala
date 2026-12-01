import sbt.*

object Dependencies {

  val catsHelper        = "com.evolutiongaming" %% "cats-helper"         % "3.13.2"
  val catsHelperLogback = "com.evolutiongaming" %% "cats-helper-logback" % "3.13.2"
  val smetrics          = "com.evolutiongaming" %% "smetrics"            % "3.0.0"
  val scache            = "com.evolution"       %% "scache"              % "6.0.2"
  val skafka            = "com.evolutiongaming" %% "skafka"              % "21.0.5"
  val sstream           = "com.evolutiongaming" %% "sstream"             % "1.3.0"
  val scassandra        = "com.evolutiongaming" %% "scassandra"          % "5.9.0"
  val cassandraSync     = "com.evolutiongaming" %% "cassandra-sync"      % "4.1.0"
  val scassandraV4      = "com.evolution"       %% "scassandra-v4"       % "5.9.0"
  val cassandraSyncV4   = "com.evolution"       %% "cassandra-sync"      % "5.0.0"
  val random            = "com.evolution"       %% "random"              % "1.0.5"
  val retry             = "com.evolutiongaming" %% "retry"               % "3.1.0"
  val playJsonJsoniter  = "com.evolution"       %% "play-json-jsoniter"  % "1.5.1"

  /** Transitive dependencies pinned to versions without known vulnerabilities.
    *
    * These are declared as direct dependencies of the modules that pull them in, on top of being listed in
    * `dependencyOverrides`: overrides only affect the resolution of this build and are not published to the POM, so on
    * their own they leave the consumers of the library with the original, vulnerable versions.
    *
    * Do not pin what upstream already pins. Since 5.7.0 `scassandra` pins Guava, Netty and Jackson itself, so
    * `persistence-cassandra` needs no pins for them here. Adding one anyway would risk holding them back: a pin that
    * falls behind `scassandra` downgrades a patched version instead of raising an unpatched one.
    *
    * `scassandra-v4` pins none of them: Guava is shaded into the Java driver 4, Netty comes from the driver at a
    * patched version, while Jackson comes from the driver at a vulnerable one, so `persistence-cassandra-v4` pins it.
    */
  object Pinned {
    // comes from `skafka` via `kafka-clients`, which still brings 1.10.2
    val lz4 = "at.yawk.lz4" % "lz4-java" % "1.14.1"

    // Raises Jackson for `persistence-cassandra-v4`, which gets 2.20.1 from the Java driver 4.
    // The `journal` module gets all of its Jackson artifacts from `kafka-journal`, including `jackson-module-scala`
    // and `jackson-datatype-*`, which are not pinned here. `jackson-module-scala` refuses to work with
    // `jackson-databind` of another minor version, so the pin must stay on the minor version `kafka-journal` brings
    // (2.23.x as of 11.3.0).
    // The version also matches what `scassandra` resolves to, so that the build-wide `dependencyOverrides` does not
    // drag `persistence-cassandra` down to an older Jackson than it gets today.
    private val jacksonVersion = "2.23.0"
    val jackson = Seq(
      "com.fasterxml.jackson.core" % "jackson-core"     % jacksonVersion,
      "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
    )

    val all = lz4 +: jackson
  }

  object Cats {
    private val version       = "2.13.0"
    private val effectVersion = "3.7.1"
    val core                  = "org.typelevel" %% "cats-core"           % version
    val mtl                   = "org.typelevel" %% "cats-mtl"            % "1.7.0"
    val effect                = "org.typelevel" %% "cats-effect"         % effectVersion
    val effectTestkit         = "org.typelevel" %% "cats-effect-testkit" % effectVersion
  }

  object Scodec {
    val coreScala213 = "org.scodec" %% "scodec-core" % "1.11.11"
    val coreScala3   = "org.scodec" %% "scodec-core" % "2.3.3"
    val bits         = "org.scodec" %% "scodec-bits" % "1.2.5"
  }

  object KafkaJournal {
    private val version = "11.3.0"
    val journal         = "com.evolution" %% "kafka-journal" % version
  }

  object Monocle {
    private val version = "3.3.0"
    val core            = "dev.optics" %% "monocle-core"  % version
    val `macro`         = "dev.optics" %% "monocle-macro" % version
  }

  object PureConfig {
    private val version    = "0.17.11"
    lazy val Generic       = "com.github.pureconfig" %% "pureconfig-generic"        % version
    lazy val GenericScala3 = "com.github.pureconfig" %% "pureconfig-generic-scala3" % version
  }

  object Testing {
    val munit = "org.scalameta" %% "munit" % "1.3.6"

    object Testcontainers {
      private val version = "0.44.1"
      val munit           = "com.dimafeng" %% "testcontainers-scala-munit"     % version
      val kafka           = "com.dimafeng" %% "testcontainers-scala-kafka"     % version
      val cassandra       = "com.dimafeng" %% "testcontainers-scala-cassandra" % version
    }
  }

}
