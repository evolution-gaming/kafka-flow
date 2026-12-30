package com.evolutiongaming.kafka.flow.kafkapersistence

import cats.data.NonEmptyList
import cats.effect.unsafe.IORuntime
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.dimafeng.testcontainers.KafkaContainer
import com.evolutiongaming.catshelper.{FromTry, LogOf}
import com.evolutiongaming.kafka.flow.{ForAllKafkaSuite, KafkaKey}
import com.evolutiongaming.skafka.producer.{Producer, ProducerConfig, ProducerOf}
import com.evolutiongaming.skafka.{CommonConfig, Offset, Partition, TopicPartition}
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig}
import org.apache.kafka.common.protocol.Errors

import java.util.Properties
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Reproduces the failure of a partition that has been idle for longer than the broker's
  * `transactional.id.expiration.ms` (7 days by default). The broker forgets a `transactional.id` that runs no
  * transactions, even while its producer is alive, and the first transaction after that puts the producer in a fatal
  * state. The keep-alive in [[KafkaPersistenceModule.cachingTransactional]] prevents it.
  */
class ExpiredTransactionalIdSpec extends ForAllKafkaSuite {

  // above the 60s that `awaitExpiry` allows, so that it fails first
  override def munitTimeout: Duration = 2.minutes

  override def kafkaContainer: KafkaContainer = {
    val broker = super.kafkaContainer
    broker.container.withEnv("KAFKA_TRANSACTIONAL_ID_EXPIRATION_MS", "3000")
    broker.container.withEnv("KAFKA_TRANSACTION_REMOVE_EXPIRED_TRANSACTION_CLEANUP_INTERVAL_MS", "1000")
    broker
  }

  implicit val ioRuntime: IORuntime = IORuntime.global
  implicit val logOf: LogOf[IO]     = LogOf.slf4j[IO].unsafeRunSync()
  implicit val fromTry: FromTry[IO] = FromTry.lift

  private type Transactional = KafkaSnapshotWriteDatabase.Transactional[IO, String]

  private def transactionalProducer(transactionalId: String): Resource[IO, Producer[IO]] =
    ProducerOf
      .apply1[IO]()
      .apply(
        ProducerConfig(
          common          = CommonConfig(bootstrapServers = NonEmptyList.one(kafka.container.bootstrapServers)),
          transactionalId = transactionalId.some,
          idempotence     = true,
        )
      )
      .evalTap(_.initTransactions)

  private def awaitExpiry(transactionalId: String): IO[Unit] = {
    val props = new Properties
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.container.bootstrapServers)
    Resource.make(IO.blocking(AdminClient.create(props)))(client => IO.blocking(client.close())).use { client =>
      val known = IO.blocking {
        client.listTransactions().all().get(10, TimeUnit.SECONDS).asScala.exists(_.transactionalId == transactionalId)
      }
      (IO.sleep(500.millis) *> known).iterateWhile(identity).void.timeout(60.seconds)
    }
  }

  // matched on the message: with transaction protocol V2 (`transaction.version` 2 on the broker), kafka-clients reports
  // an expired id on the offset commit as a plain `KafkaException`, not as `InvalidPidMappingException`
  private def assertExpired(result: Either[Throwable, Unit]): Unit = result match {
    case Left(e) =>
      assert(clue(e.getMessage).contains(Errors.INVALID_PRODUCER_ID_MAPPING.message))
    case Right(()) =>
      fail("expected the first transaction after the expiry to fail, but it succeeded")
  }

  private def testIdle(name: String, prefix: String)(
    run: (Resource[IO, Transactional], String, KafkaKey) => IO[Unit]
  ): Unit =
    test(name) {
      val transactionalId = s"$prefix-tx"
      val stateTopic      = s"$prefix-state-topic"
      val inputTopic      = s"input-$stateTopic"
      val groupId         = s"$prefix-group"
      val inputPartition  = TopicPartition(inputTopic, Partition.min)

      val test = createTopic(stateTopic, 1) *> createTopic(inputTopic, 1) *>
        withJoinedConsumer(groupId, inputTopic) { groupMetadata =>
          val transactional = transactionalProducer(transactionalId).evalMap { producer =>
            KafkaSnapshotWriteDatabase.transactional[IO, String](
              snapshotTopicPartition  = TopicPartition(stateTopic, Partition.min),
              producer                = producer,
              inputTopicPartition     = inputPartition,
              groupMetadata           = IO.pure(groupMetadata.some),
              assignedOffset          = Offset.min,
              maxWritesPerTransaction = KafkaPersistenceModule.TransactionalConfig.DefaultMaxWritesPerTransaction,
            )
          }
          run(transactional, transactionalId, KafkaKey("app-id", groupId, inputPartition, "key1"))
        }

      test.unsafeRunSync()
    }

  private def testExpiry(operation: String)(run: (Transactional, KafkaKey) => IO[Unit]): Unit =
    testIdle(
      name   = s"$operation fails after the broker expired the transactional.id, until the producer is replaced",
      prefix = s"expired-transactional-id-${operation.replace(' ', '-')}",
    ) { (transactional, transactionalId, key) =>
      for {
        results <- transactional.use { idle =>
          awaitExpiry(transactionalId) *> (run(idle, key).attempt, run(idle, key).attempt).tupled
        }
        (first, second) = results
        _               = assertExpired(first)
        _               = assert(clue(second).isLeft, "expected the producer to stay in its fatal state")
        // what a restart or a rebalance does: a new producer under the same id
        _ <- transactional.use(run(_, key))
      } yield ()
    }

  testExpiry("a snapshot write")((transactional, key) => transactional.writeDatabase.persist(key, "state"))

  testExpiry("an offset commit")((transactional, _) => transactional.scheduleCommit.schedule(Offset.unsafe(1)))

  testIdle("re-committing the same offset keeps the transactional.id alive", "kept-alive-transactional-id") {
    (transactional, _, key) =>
      transactional.use { idle =>
        // well past the 3s expiry
        (IO.sleep(1.second) *> idle.scheduleCommit.schedule(Offset.min)).replicateA_(10) *>
          idle.writeDatabase.persist(key, "state")
      }
  }
}
