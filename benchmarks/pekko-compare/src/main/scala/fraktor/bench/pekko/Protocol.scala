// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.{ BlockingQueue, LinkedBlockingQueue, TimeUnit }

import scala.concurrent.duration.FiniteDuration

import org.apache.pekko.actor.ActorRef

/** How many values an actor has received, and their sum. */
final case class Tally(count: Long, checksum: Long)

object Tally:
  val Zero: Tally = Tally(0, 0)

  /** The tally of the values from 0 until `count`. */
  def sequence(count: Long): Tally = Tally(count, count * (count - 1) / 2)

final case class Receipt(id: Int, tally: Tally)

/** Tells `complete` the tally of every `size` messages. */
final case class Batch(size: Long, complete: BlockingQueue[Tally])

final case class ActorInit(id: Int, stopped: BlockingQueue[Receipt], batch: Option[Batch])

/** The messages of `Work` in `benchmarks/actor-compare`. Every send creates a new one. */
enum Work:
  case Tell(value: Long)
  case Snapshot(reply: BlockingQueue[Tally])
  case Probe(value: Long, reply: BlockingQueue[Receipt])
  case Ping(sequence: Long, rounds: Long, initiator: ActorRef, responder: ActorRef, complete: BlockingQueue[Tally])
  case Pong(sequence: Long, rounds: Long, initiator: ActorRef, responder: ActorRef, complete: BlockingQueue[Tally])
  case Stop

/** The implementation under test. */
trait Backend:
  def name: String

  /** Creates one actor for each `ActorInit`, in order. */
  def spawnBatch(actors: Vector[ActorInit]): Vector[ActorRef]

  /** Stops everything and returns how many messages were not delivered. */
  def shutdown(): Long

final class ScenarioFailure(message: String) extends RuntimeException(message)

def replies[T](): BlockingQueue[T] = LinkedBlockingQueue[T]()

def awaitReply[T](queue: BlockingQueue[T], operation: String, timeout: FiniteDuration): T =
  Option(queue.poll(timeout.toNanos, TimeUnit.NANOSECONDS))
    .getOrElse(throw ScenarioFailure(s"$operation: no reply within $timeout"))

def check(actual: Tally, expected: Tally, operation: String): Unit =
  if actual != expected then throw ScenarioFailure(s"$operation: received $actual instead of $expected")
