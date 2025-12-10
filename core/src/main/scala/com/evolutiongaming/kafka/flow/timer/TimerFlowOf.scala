package com.evolutiongaming.kafka.flow.timer

import cats.{Applicative, Monad, MonadThrow}
import cats.effect.Resource
import cats.effect.syntax.all.*
import cats.effect.kernel.Resource.ExitCase
import cats.syntax.all.*
import com.evolutiongaming.catshelper.Log.Mdc
import com.evolutiongaming.catshelper.{Log, LogOf}
import com.evolutiongaming.kafka.flow.KeyContext
import com.evolutiongaming.kafka.flow.persistence.FlushBuffers
import com.evolutiongaming.skafka.Offset

import java.time.Instant
import scala.concurrent.duration.*

trait TimerFlowOf[F[_]] {

  def apply(
    context: KeyContext[F],
    persistence: FlushBuffers[F],
    timers: TimerContext[F]
  )(implicit logOf: LogOf[F]): Resource[F, TimerFlow[F]]
}
object TimerFlowOf {

  /** Performs persist based on the difference between the state offset and current offset and idle time since the state
    * was last touched.
    *
    * Removes the state from memory after it is persisted.
    *
    * @param fireEvery
    *   How often the check should be performed. The interval is counted from the last processed record. A key that
    *   stays idle for longer than `fireEvery` is then checked every `fireEvery`, and once more when `maxIdle` runs out.
    * @param maxOffsetDifference
    *   How many events could have happened without updates to the state before persist is initiated.
    * @param maxIdle
    *   How long since the state was recovered, or last record was processed should pass before persist is initiated.
    */
  def unloadOrphaned[F[_]: MonadThrow](
    fireEvery: FiniteDuration = 10.minutes,
    maxOffsetDifference: Int  = 100000,
    maxIdle: FiniteDuration   = 10.minutes,
    flushOnRevoke: Boolean    = false,
  ): TimerFlowOf[F] =
    new TimerFlowOf[F] {
      override def apply(context: KeyContext[F], persistence: FlushBuffers[F], timers: TimerContext[F])(
        implicit logOf: LogOf[F]
      ): Resource[F, TimerFlow[F]] = {
        def afterFireEvery(instant: Instant): Instant =
          instant.plusMillis(fireEvery.toMillis)

        // A check is due `fireEvery` after the key was last touched. A key idle for longer than that would get a time in
        // the past and be checked again on every timer trigger, so it waits `fireEvery` from now instead, but never past
        // the moment it expires.
        def nextCheckAt(now: Instant, touchedAt: Instant, expiredAt: Instant): Instant = {
          val sinceTouched = afterFireEvery(touchedAt)
          val sinceNow     = afterFireEvery(now)
          if (sinceTouched.isAfter(now)) sinceTouched
          else if (expiredAt.isBefore(sinceNow)) expiredAt
          else sinceNow
        }

        val acquire = Resource.eval {
          for {
            log         <- logOf(classOf[TimerFlowOf[F]]).map(_.withMdc(Mdc.Eager("key" -> context.key)))
            current     <- timers.current
            persistedAt <- timers.persistedAt
            committedAt  = persistedAt getOrElse current
            _           <- context.hold(committedAt.offset)
            _           <- timers.registerProcessing(afterFireEvery(committedAt.clock))
          } yield new TimerFlow[F] {
            def onTimer: F[Unit] = for {
              current         <- timers.current
              processedAt     <- timers.processedAt
              touchedAt        = processedAt getOrElse committedAt
              expiredAt        = touchedAt.clock plusMillis maxIdle.toMillis
              expired          = current.clock isAfter expiredAt
              offsetDifference = current.offset.value - touchedAt.offset.value
              canUnload        = expired || offsetDifference > maxOffsetDifference
              _ <-
                if (canUnload) {
                  log.info(s"flush, offset difference: $offsetDifference") *>
                    persistence.flush *>
                    context.remove
                } else {
                  timers.registerProcessing(nextCheckAt(current.clock, touchedAt.clock, expiredAt))
                }
            } yield ()
          }
        }

        val cancel = flushOnCancel.apply(context, persistence, timers)

        if (flushOnRevoke) acquire <* cancel else acquire
      }
    }

  /** Performs flush periodically.
    *
    * The flush will be called every `persistEvery` FiniteDuration.
    *
    * Note that using `ignorePersistErrors` can cause the persisted state to become inconsistent with the committed
    * offset. For example, if 9 out of 10 snapshots were persisted successfully but the last persisting fails, no new
    * offset will be committed. Therefore, in case of an application crash or offset rebalance, the state will be
    * restored from these snapshots and some messages will be reprocessed again, so it's important to have an idempotent
    * processing logic
    *
    * @param fireEvery
    *   the interval at which `onTimer` triggers
    * @param persistEvery
    *   the interval at which the state will be persisted
    * @param flushOnRevoke
    *   controls whether persistence flushing should happen on partition revocation
    * @param ignorePersistErrors
    *   if true, a failure to persist the state will not fail the computation. Instead, a warning will be logged and a
    *   new offset for the key will not be `held`, so as a result no new offset will be committed for the partition.
    */
  def persistPeriodically[F[_]: MonadThrow](
    fireEvery: FiniteDuration    = 1.minute,
    persistEvery: FiniteDuration = 1.minute,
    flushOnRevoke: Boolean       = false,
    ignorePersistErrors: Boolean = false,
  ): TimerFlowOf[F] = new TimerFlowOf[F] {
    override def apply(context: KeyContext[F], persistence: FlushBuffers[F], timers: TimerContext[F])(
      implicit logOf: LogOf[F]
    ): Resource[F, TimerFlow[F]] = {
      def register(current: Timestamp): F[Unit] =
        timers.registerProcessing(current.clock plusMillis fireEvery.toMillis)

      val acquire = Resource.eval {
        for {
          log         <- logOf(classOf[TimerFlowOf[F]]).map(_.withMdc(Mdc.Eager("key" -> context.key)))
          current     <- timers.current
          persistedAt <- timers.persistedAt
          committedAt  = persistedAt getOrElse current
          _           <- context.hold(committedAt.offset)
          _           <- register(current)
        } yield new TimerFlow[F] {
          def onTimer: F[Unit] = for {
            current       <- timers.current
            persistedAt   <- timers.persistedAt
            flushedAt      = persistedAt getOrElse committedAt
            triggerFlushAt = flushedAt.clock plusMillis persistEvery.toMillis
            canPersist     = (current.clock compareTo triggerFlushAt) >= 0
            _ <- MonadThrow[F]
              .whenA(canPersist)(
                persistence.attemptToPersist(
                  ignorePersistErrors = ignorePersistErrors,
                  context             = context,
                  currentOffset       = current.offset
                )(log)
              )
            _ <- register(current)
          } yield ()
        }
      }

      val cancel = flushOnCancel.apply(context, persistence, timers)

      if (flushOnRevoke) acquire <* cancel else acquire
    }
  }

  /** Combines [[unloadOrphaned]] with [[persistPeriodically]] in a single TimerFlow. A key is unloaded only once its
    * state is persisted: an ignored persist failure keeps it loaded, holding its offset.
    *
    * @param fireEvery
    *   the interval at which `onTimer` triggers
    * @param persistEvery
    *   the interval at which the state will be persisted
    * @param maxOffsetDifference
    *   How many events could have happened without updates to the state before persist is initiated.
    * @param maxIdle
    *   How long since the state was recovered, or last record was processed should pass before persist is initiated.
    * @param flushOnRevoke
    *   controls whether persistence flushing should happen on partition revocation
    * @param ignorePersistErrors
    *   if true, a failure to persist the state will not fail the computation. Instead, a warning will be logged, a new
    *   offset for the key will not be `held`, so no new offset will be committed for the partition, and the key is not
    *   unloaded: it stays in memory until a later tick persists it, so keys accumulate while the store keeps failing.
    */
  def persistPeriodicallyAndUnloadOrphaned[F[_]: MonadThrow](
    fireEvery: FiniteDuration    = 1.minute,
    persistEvery: FiniteDuration = 1.minute,
    maxOffsetDifference: Int     = 100000,
    maxIdle: FiniteDuration      = 10.minutes,
    flushOnRevoke: Boolean       = false,
    ignorePersistErrors: Boolean = false,
  ): TimerFlowOf[F] = new TimerFlowOf[F] {
    override def apply(context: KeyContext[F], persistence: FlushBuffers[F], timers: TimerContext[F])(
      implicit logOf: LogOf[F]
    ): Resource[F, TimerFlow[F]] = {
      def register(touchedAt: Timestamp): F[Unit] =
        timers.registerProcessing(touchedAt.clock plusMillis fireEvery.toMillis)

      val acquire: Resource[F, TimerFlow[F]] = Resource.eval {
        for {
          log         <- logOf(classOf[TimerFlowOf[F]]).map(_.withMdc(Mdc.Eager("key" -> context.key)))
          current     <- timers.current
          persistedAt <- timers.persistedAt
          committedAt  = persistedAt getOrElse current
          _           <- context.hold(committedAt.offset)
          _           <- register(committedAt)
        } yield new TimerFlow[F] {
          def onTimer: F[Unit] = for {
            current         <- timers.current
            processedAt     <- timers.processedAt
            persistedAt     <- timers.persistedAt
            touchedAt        = processedAt getOrElse committedAt
            expiredAt        = touchedAt.clock plusMillis maxIdle.toMillis
            offsetDifference = current.offset.value - touchedAt.offset.value
            flushedAt        = persistedAt getOrElse committedAt
            triggerFlushAt   = flushedAt.clock plusMillis persistEvery.toMillis
            expired          = current.clock isAfter expiredAt
            canUnload        = expired || offsetDifference > maxOffsetDifference
            canPersist       = (current.clock compareTo triggerFlushAt) >= 0
            persisted <-
              if (canPersist || canUnload)
                persistence.attemptToPersist(
                  ignorePersistErrors = ignorePersistErrors,
                  context             = context,
                  currentOffset       = current.offset
                )(log)
              else false.pure[F]
            // `remove` drops the held offset: unloading unpersisted state would commit past it
            _ <- Applicative[F].whenA(canUnload && persisted)(
              log.info(s"flush, offset difference: $offsetDifference") *> context.remove
            )
            _ <- register(current)
          } yield ()
        }
      }

      val cancel = flushOnCancel.apply(context, persistence, timers)

      if (flushOnRevoke) acquire <* cancel else acquire
    }
  }

  /** Performs flush when `Resource` is cancelled only */
  def flushOnCancel[F[_]: Monad]: TimerFlowOf[F] = new TimerFlowOf[F] {
    override def apply(context: KeyContext[F], persistence: FlushBuffers[F], timers: TimerContext[F])(
      implicit logOf: LogOf[F]
    ): Resource[F, TimerFlow[F]] =
      logOf(classOf[TimerFlowOf[F]]).toResource.map(_.withMdc(Mdc.Eager("key" -> context.key))).flatMap { log =>
        val cancel = context.holding flatMap { holding =>
          Applicative[F].whenA(holding.isDefined) {
            log.info(s"flush on revoke, holding offset: $holding") *>
              persistence.flush *>
              context.remove
          }
        }

        Resource.makeCase(TimerFlow.empty.pure) {
          case (_, ExitCase.Succeeded) =>
            cancel
          case (_, ExitCase.Canceled) =>
            cancel
          // there is no point to try flushing if it failed with an error
          // the state might not be consistend and storage not accessible
          // plus this is a concurrent operation, and we do not want anything
          // to happen concurrently for a specific key
          case (_, _) => ().pure[F]
        }
      }
  }

  private implicit class AttemptToPersist[F[_]: MonadThrow](persistence: FlushBuffers[F]) {

    /** Flushes and, on success, holds `currentOffset`; returns whether the state was persisted. */
    def attemptToPersist(ignorePersistErrors: Boolean, context: KeyContext[F], currentOffset: Offset)(
      log: Log[F]
    ): F[Boolean] =
      persistence.flush.attempt.flatMap {
        case Left(err) if ignorePersistErrors =>
          // 'context' will continue holding the previous offset from the last time the state was persisted
          // and offsets committed (or just the last committed offset if no state has ever been persisted before).
          // Thus, when calculating the next offset to commit in `PartitionFlow#offsetToCommit` it will take
          // the minimal one (previous) and won't commit any offsets
          log
            .warn(s"Failed to persist state, the error is ignored and offsets won't be committed, error: $err")
            .as(false)
        case Left(err) => err.raiseError[F, Boolean]
        case Right(_)  => context.hold(currentOffset).as(true)
      }
  }
}
