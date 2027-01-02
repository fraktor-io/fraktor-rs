// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.{ BlockingQueue, LinkedBlockingQueue, TimeUnit }

import scala.concurrent.duration.FiniteDuration

import com.typesafe.config.{ Config, ConfigFactory }
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.actor.typed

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

/** An actor of either API. Both are held as they are, so that neither pays for a wrapper. */
type Address = ActorRef | typed.ActorRef[Work]

extension (address: Address)
  def send(work: Work): Unit = address match
    case actor: ActorRef                         => actor.tell(work, ActorRef.noSender)
    case actor: typed.ActorRef[Work @unchecked] => actor ! work

/** The messages of `Work` in `benchmarks/actor-compare`. Every send creates a new one. */
enum Work:
  case Tell(value: Long)
  case Snapshot(reply: BlockingQueue[Tally])
  case Probe(value: Long, reply: BlockingQueue[Receipt])
  case Ping(sequence: Long, rounds: Long, initiator: Address, responder: Address, complete: BlockingQueue[Tally])
  case Pong(sequence: Long, rounds: Long, initiator: Address, responder: Address, complete: BlockingQueue[Tally])
  case Stop

/** The implementation under test. */
trait Backend:
  def name: String

  /** Creates one actor for each `ActorInit`, in order. */
  def spawnBatch(actors: Vector[ActorInit]): Vector[Address]

  /** Stops everything and returns how many messages were not delivered. */
  def shutdown(): Long

object Backend:
  /** The settings of every suite: one actor thread, which takes up to five messages from a mailbox in a row.
    *
    * All modules of Pekko share the class path, and the `reference.conf` of each adds its extensions to every actor
    * system. That of `pekko-actor-typed` changes the logger too. Therefore only `extension` is loaded, as in an
    * application that does not use the other modules. What remains of those are the serializers that they register,
    * and no trial serializes anything.
    */
  def config(extension: Option[String], slf4j: Boolean = false): Config =
    val extensions = "org.apache.pekko.serialization.SerializationExtension$" +: extension.toSeq
    ConfigFactory
      .parseString(s"""
        pekko.library-extensions = ${extensions.mkString("[\"", "\", \"", "\"]")}
        pekko.use-slf4j = $slf4j
        pekko.loglevel = OFF
        pekko.stdout-loglevel = OFF
        pekko.log-dead-letters = off
        pekko.actor.default-dispatcher {
          executor = fork-join-executor
          fork-join-executor { parallelism-min = 1, parallelism-max = 1 }
          throughput = 5
        }
      """)
      .withFallback(ConfigFactory.load())

/** Asks a counter of dead letters for its total. */
final case class ReadUndelivered(reply: BlockingQueue[Long])

final class ScenarioFailure(message: String) extends RuntimeException(message)

def replies[T](): BlockingQueue[T] = LinkedBlockingQueue[T]()

def awaitReply[T](queue: BlockingQueue[T], operation: String, timeout: FiniteDuration): T =
  Option(queue.poll(timeout.toNanos, TimeUnit.NANOSECONDS))
    .getOrElse(throw ScenarioFailure(s"$operation: no reply within $timeout"))

def check(actual: Tally, expected: Tally, operation: String): Unit =
  if actual != expected then throw ScenarioFailure(s"$operation: received $actual instead of $expected")
