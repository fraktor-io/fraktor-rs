// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.BlockingQueue

import scala.concurrent.Await
import scala.concurrent.duration.FiniteDuration

import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.{ Actor, ActorRef, ActorSystem, AllDeadLetters, Props, SupervisorStrategy }
import org.apache.pekko.pattern.gracefulStop

private final case class SpawnBatch(actors: Vector[ActorInit], reply: BlockingQueue[Vector[Address]])

private final class Guardian(worker: ActorInit => Worker) extends Actor:
  override val supervisorStrategy: SupervisorStrategy = SupervisorStrategy.stoppingStrategy

  override def receive: Receive = { case SpawnBatch(actors, reply) =>
    reply.put(actors.map(init => context.actorOf(Props(WorkerActor(worker(init))))))
  }

private final class WorkerActor(worker: Worker) extends Actor:
  override def receive: Receive = { case work: Work => if worker.receive(work) then context.stop(self) }

  override def postStop(): Unit = worker.stopped()

private final class DeadLetterCounter extends Actor:
  private var undelivered = 0L

  override def receive: Receive = {
    case _: AllDeadLetters      => undelivered += 1
    case ReadUndelivered(reply) => reply.put(undelivered)
  }

/** Apache Pekko's classic actors on one dispatcher thread, as `fraktor_classic_std` runs. */
final class ClassicBackend(timeout: FiniteDuration, worker: ActorInit => Worker = Worker(_)) extends Backend:
  override val name: String = "pekko_classic_jvm"

  private val system = ActorSystem("CompareClassic", ClassicBackend.config)
  private val guardian = system.actorOf(Props(Guardian(worker)))
  private val deadLetters = system.actorOf(Props(DeadLetterCounter()))
  system.eventStream.subscribe(deadLetters, classOf[AllDeadLetters])

  override def spawnBatch(actors: Vector[ActorInit]): Vector[Address] =
    val reply = replies[Vector[Address]]()
    guardian.tell(SpawnBatch(actors, reply), ActorRef.noSender)
    awaitReply(reply, "spawn", timeout)

  override def shutdown(): Long =
    try
      // Stops the workers first: whatever is left in their mailboxes has then been published as dead letters. The
      // counter reads its messages in order, so that its reply covers all of them.
      Await.result(gracefulStop(guardian, timeout), timeout)
      val reply = replies[Long]()
      deadLetters.tell(ReadUndelivered(reply), ActorRef.noSender)
      awaitReply(reply, "shutdown", timeout)
    finally Await.result(system.terminate(), timeout): Unit

private object ClassicBackend:
  /** The class path holds `pekko-actor-typed`, whose `reference.conf` adds typed extensions and another logger to every
    * actor system. This takes both out again, as in an application that uses classic actors only. What remains are
    * the serializers that the file registers, and no trial serializes anything.
    */
  private val config = ConfigFactory
    .parseString("""
      pekko.library-extensions = ["org.apache.pekko.serialization.SerializationExtension$"]
      pekko.use-slf4j = off
    """)
    .withFallback(Backend.config)
