// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.{ BlockingQueue, CyclicBarrier }

import scala.concurrent.duration.FiniteDuration

/** Runs a scenario's batch as often as the measurement needs. Set-up and tear-down stay outside of it. */
trait Repeat:
  def repeat(batch: () => Unit): Unit

/** The scenarios of a suite on a running implementation. */
trait Workloads:
  /** The name of the implementation. */
  def name: String

  def run(scenario: String, batches: Repeat): Unit

  /** Runs `holding` while `count` actors or streams are idle, each of which has handled one message or element. */
  def hold(count: Int)(holding: => Unit): Unit

  /** Stops everything and fails when a message was not delivered. */
  def shutdown(): Unit

def unknownTrial(name: String): Nothing = throw IllegalArgumentException(s"unknown trial $name")

enum Scenario(val id: String, val messagesPerBatch: Long):
  case PingPong extends Scenario("ping_pong", 2 * Scenario.Rounds)
  case TellThroughput extends Scenario("tell_throughput", Scenario.Messages)
  case MpscContention extends Scenario("mpsc_contention", Scenario.Messages)
  case SpawnLifecycle extends Scenario("spawn_lifecycle", Scenario.Actors)

object Scenario:
  val Rounds = 1_000L
  val Messages = 10_000L
  val Actors = 1_000
  val Producers = 4

/** The scenarios of `benchmarks/actor-compare/benches/actor_compare/scenarios.rs`, with the same checks. */
final class Scenarios(backend: Backend, timeout: FiniteDuration) extends Workloads:
  import Scenario.*

  override val name: String = backend.name

  override def run(scenario: String, batches: Repeat): Unit =
    run(Scenario.values.find(_.id == scenario).getOrElse(unknownTrial(scenario)), batches)

  override def shutdown(): Unit =
    val undelivered = backend.shutdown()
    if undelivered != 0 then throw ScenarioFailure(s"$undelivered messages became dead letters")

  def run(scenario: Scenario, batches: Repeat): Unit = scenario match
    case PingPong       => pingPong(batches)
    case TellThroughput => receiveBatches(batches, tellRange(_, 0, Messages))
    case MpscContention => mpscContention(batches)
    case SpawnLifecycle => batches.repeat(() => hold(Actors)(()))

  /** Spawns `count` actors, waits until each has answered one message, runs `holding`, and stops them. */
  override def hold(count: Int)(holding: => Unit): Unit =
    val actors = Running(count, None)
    val reply = replies[Receipt]()
    for (actor, id) <- actors.refs.zipWithIndex do actor.send(Work.Probe(id, reply))
    checkReceipts(reply, count, "first reply", Tally(1, _))
    holding
    actors.stop(Tally(1, _))

  private def pingPong(batches: Repeat): Unit =
    val pair = Running(2, None)
    val Vector(initiator, responder) = pair.refs: @unchecked
    val complete = replies[Tally]()
    val expected = Tally.sequence(Rounds)
    batches.repeat: () =>
      responder.send(Work.Ping(0, Rounds, initiator, responder, complete))
      check(awaitReply(complete, "ping-pong", timeout), expected, "ping-pong")
      check(snapshot(responder), expected, "ping-pong responder")
    pair.stop(_ => Tally.Zero)

  /** Has `deliver` send one batch to an actor and waits until the actor has counted all of it. */
  private def receiveBatches(batches: Repeat, deliver: Address => Unit): Unit =
    val complete = replies[Tally]()
    val actor = Running(1, Some(Batch(Messages, complete)))
    val expected = Tally.sequence(Messages)
    batches.repeat: () =>
      deliver(actor.refs.head)
      val received = complete.poll(timeout.toNanos, java.util.concurrent.TimeUnit.NANOSECONDS)
      // An incomplete batch never signals, so ask for what did arrive.
      check(if received == null then snapshot(actor.refs.head) else received, expected, "delivery")
    actor.stop(_ => Tally.Zero)

  private def mpscContention(batches: Repeat): Unit =
    val barrier = CyclicBarrier(Producers)
    val finished = replies[Unit]()
    val perProducer = Messages / Producers
    val starts = Vector.fill(Producers)(replies[Address]())
    val threads = starts.zipWithIndex.map: (start, producer) =>
      Thread
        .ofPlatform()
        .daemon()
        .name(s"compare-producer-$producer")
        .start: () =>
          try
            while true do
              val actor = start.take()
              barrier.await()
              tellRange(actor, producer * perProducer, (producer + 1) * perProducer)
              finished.put(())
          catch case _: InterruptedException => ()
    try
      receiveBatches(
        batches,
        actor =>
          starts.foreach(_.put(actor))
          starts.foreach(_ => awaitReply(finished, "producer batch", timeout)),
      )
    finally threads.foreach(_.interrupt())

  private def tellRange(actor: Address, first: Long, end: Long): Unit =
    var value = first
    while value < end do
      actor.send(Work.Tell(value))
      value += 1

  private def snapshot(actor: Address): Tally =
    val reply = replies[Tally]()
    actor.send(Work.Snapshot(reply))
    awaitReply(reply, "snapshot", timeout)

  private def checkReceipts(receipts: BlockingQueue[Receipt], count: Int, operation: String, expected: Int => Tally) =
    val seen = Array.fill(count)(false)
    for _ <- 0 until count do
      val Receipt(id, tally) = awaitReply(receipts, operation, timeout)
      if id < 0 || id >= count || seen(id) then throw ScenarioFailure(s"$operation: invalid or duplicate actor ID $id")
      seen(id) = true
      check(tally, expected(id), s"$operation of actor $id")
    if receipts.poll() != null then throw ScenarioFailure(s"$operation: unexpected extra receipt")

  private final class Running(count: Int, batch: Option[Batch]):
    private val stopped = replies[Receipt]()
    val refs: Vector[Address] = backend.spawnBatch(Vector.tabulate(count)(ActorInit(_, stopped, batch)))

    def stop(expected: Int => Tally): Unit =
      refs.foreach(_.send(Work.Stop))
      checkReceipts(stopped, count, "stop", expected)
