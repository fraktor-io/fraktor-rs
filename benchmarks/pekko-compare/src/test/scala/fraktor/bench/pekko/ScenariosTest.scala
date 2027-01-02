// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import scala.concurrent.duration.*

import org.scalatest.funsuite.AnyFunSuite

import TestTime.{ dilated, timeout }

/** Runs the scenarios on real actor systems, with correct and with deliberately broken actors. */
final class ScenariosTest extends AnyFunSuite:
  /** How long a batch with a lost message is waited for. */
  private val lossTimeout = 2.seconds.dilated

  private def failure(scenario: Scenario, timeout: FiniteDuration)(worker: ActorInit => Worker): String =
    val backend = ClassicBackend(timeout, worker)
    try intercept[ScenarioFailure](Scenarios(backend, timeout).run(scenario, batch => batch())).getMessage
    finally backend.shutdown()

  for scenario <- Scenario.values do
    test(s"${scenario.id} receives every message of repeated batches") {
      val backend = ClassicBackend(timeout)
      var batches = 0
      Scenarios(backend, timeout).run(
        scenario,
        batch =>
          for _ <- 0 until 3 do
            batch()
            batches += 1,
      )
      assert(backend.shutdown() == 0)
      assert(batches == 3)
    }

  for scenario <- Seq(Scenario.TellThroughput, Scenario.MpscContention) do
    test(s"${scenario.id} reports a dropped message") {
      val message = failure(scenario, lossTimeout)(DroppingWorker(_))
      assert(message == s"delivery: received Tally(9999,${49995000 - 1234}) instead of Tally(10000,49995000)")
    }

  for scenario <- Scenario.values do
    test(s"${scenario.id} reports work that is counted but not done") {
      val message = failure(scenario, timeout)(IdleWorker(_))
      assert(message.contains(",0) instead of Tally("), message)
    }

  test("ping_pong reports a reply that never comes") {
    assert(failure(Scenario.PingPong, lossTimeout)(DeafWorker(_)) == s"ping-pong: no reply within $lossTimeout")
  }

  for (moment, worker) <- Seq[(String, ActorInit => Worker)](
      "right before" -> (Worker(_)),
      "during" -> (LingeringWorker(_)),
    )
  do
    test(s"messages that become dead letters $moment the shutdown count as undelivered") {
      for round <- 1 to 5 do
        val backend = ClassicBackend(timeout, worker)
        val actor = backend.spawnBatch(Vector(ActorInit(0, replies(), None))).head
        actor ! Work.Stop
        for value <- 1 to 1_000 do actor ! Work.Tell(value)
        assert(backend.shutdown() == 1_000, s"in round $round")
    }

/** Loses one message. */
private final class DroppingWorker(init: ActorInit) extends Worker(init):
  override protected def record(value: Long): Unit = if value != 1234 then super.record(value)

/** Counts its messages without reading them, as code whose work the compiler has removed would. */
private final class IdleWorker(init: ActorInit) extends Worker(init):
  override protected def record(value: Long): Unit = super.record(0)

/** Ignores everything. */
private final class DeafWorker(init: ActorInit) extends Worker(init):
  override def receive: Receive = { case _ => () }

/** Keeps its mailbox open for a while after it was told to stop, so that the messages in it become dead letters late. */
private final class LingeringWorker(init: ActorInit) extends Worker(init):
  override def receive: Receive = { case Work.Stop =>
    super.receive(Work.Stop)
    Thread.sleep(100.millis.dilated.toMillis)
  }
