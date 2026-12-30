/-
The settings of UDP, the reads of one batch and the part of a datagram that a buffer carries,
translated from the Quint contract `crates/actor/domain/specs/interface/udp_limits_contract.qnt`, which
cites Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f) at each declaration. The paths below are
under `actor/src/main/scala/org/apache/pekko/`. Numbers are unbounded here, so none wraps around.
-/
namespace UdpLimits.Spec

/-- `INT_MAX` (`io/Udp.scala:226`). -/
def intMax : Int := 2147483647

/-- `Config`: the numbers before a check. No limit of the channels is `none`
(`io/SelectionHandler.scala:42-47`, `io/Udp.scala:215-218`). -/
structure Config where
  maxChannels : Option Int
  associationRetries : Int
  nrOfSelectors : Int
  directBufferSize : Int
  directBufferPoolLimit : Int
  receiveThroughput : Int

/-- `Setting`: the settings that have a range. -/
inductive Setting where
  | maxChannels | associationRetries | nrOfSelectors | directBufferSize | directBufferPoolLimit

/-- The place of a setting in the order in which Pekko reads them: the base class first
(`io/SelectionHandler.scala:42-47`), then `UdpSettings` (`io/Udp.scala:215-216`), and the pool last
(`io/Udp.scala:252-253`). -/
def Setting.place : Setting → Nat
  | .maxChannels => 0
  | .associationRetries => 1
  | .nrOfSelectors => 2
  | .directBufferSize => 3
  | .directBufferPoolLimit => 4

/-- `inRange` (`io/SelectionHandler.scala:42-47`, `io/Udp.scala:215,224-228`,
`io/DirectByteBufferPool.scala:39`). -/
def InRange (c : Config) : Setting → Prop
  | .maxChannels => ∀ channels, c.maxChannels = some channels → 0 < channels
  | .associationRetries => 0 ≤ c.associationRetries
  | .nrOfSelectors => 0 < c.nrOfSelectors
  | .directBufferSize => c.directBufferSize < intMax
  | .directBufferPoolLimit => 0 ≤ c.directBufferPoolLimit

/-- `checked`, for a configuration that is refused: the setting is out of its range, and the settings
that Pekko reads before are not. -/
def Refuses (c : Config) (s : Setting) : Prop :=
  ¬ InRange c s ∧ ∀ earlier : Setting, earlier.place < s.place → InRange c earlier

/-- `channelsPerSelector` (`io/Udp.scala:222`): the greatest number of channels that every selector can
have, and 1 when there are more selectors than channels. -/
def Share (channels selectors share : Int) : Prop :=
  1 ≤ share ∧ channels < (share + 1) * selectors ∧ (share * selectors ≤ channels ∨ share = 1)

/-- `carriedBytes` (`util/ByteString.scala:451-456`, `io/UdpListener.scala:104`): all bytes that fit, and
no more than there are. -/
def Carries (buffer bytes carried : Nat) : Prop :=
  carried ≤ buffer ∧ carried ≤ bytes ∧ (carried = buffer ∨ carried = bytes)

/-- How many reads follow the first one in a batch of a listener that never runs dry
(`io/UdpListener.scala:103-116`). -/
def followUps (receiveThroughput : Int) : Nat := receiveThroughput.toNat

end UdpLimits.Spec
