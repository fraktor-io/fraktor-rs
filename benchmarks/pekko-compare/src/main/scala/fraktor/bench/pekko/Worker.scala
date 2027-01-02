// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import org.apache.pekko.actor.{ Actor, ActorRef }

/** The actor of every scenario. It adds up what it receives, so that no message can be skipped unnoticed. */
class Worker(init: ActorInit) extends Actor:
  private var count = 0L
  private var checksum = 0L
  private var stopping = false

  protected def record(value: Long): Unit =
    count += 1
    checksum += value

  override def receive: Receive = { case work: Work => perform(work) }

  override def postStop(): Unit =
    if stopping then init.stopped.put(Receipt(init.id, tally))

  private def tally: Tally = Tally(count, checksum)

  private def snapshot(): Tally =
    val current = tally
    count = 0
    checksum = 0
    current

  private def perform(work: Work): Unit = work match
    case Work.Tell(value) =>
      record(value)
      init.batch.foreach(batch => if count == batch.size then batch.complete.put(snapshot()))
    case Work.Snapshot(reply) => reply.put(snapshot())
    case Work.Probe(value, reply) =>
      record(value)
      reply.put(Receipt(init.id, tally))
    case Work.Ping(sequence, rounds, initiator, responder, complete) =>
      record(sequence)
      initiator.tell(Work.Pong(sequence, rounds, initiator, responder, complete), ActorRef.noSender)
    case Work.Pong(sequence, rounds, initiator, responder, complete) =>
      record(sequence)
      if sequence + 1 == rounds then complete.put(snapshot())
      else responder.tell(Work.Ping(sequence + 1, rounds, initiator, responder, complete), ActorRef.noSender)
    case Work.Stop =>
      stopping = true
      context.stop(self)
