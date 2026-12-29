/-
Proofs about `fraktor-remote-domain` (#2404, stage 1B) against the stage 1A Quint
specifications under `crates/remote/kernel/specs/`:

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `stream_id_round_trip` | `remote_framing.qnt` | `readStreamId`, `recognizedStream` |
| `unknown_stream_rejected` | `remote_framing.qnt` | `beginEmitWith(true, true)`, `recognizedStream` |
| `large_limit_only_for_large_stream` | `remote_framing.qnt` | `frameLimit` |
| `envelope_capacity_conserved`, `envelope_exact_limit_accepted`, `envelope_oversize_rejected`, `rejected_envelope_stays_rejected` | `remote_outbound_framing.qnt` | `push`, `appendChunk`, `chunkCapacity`, `rejectedBufferIsFrozen` |
| `frame_length_decode_spec`, `frame_length_decodes_little_endian` | `remote_framing.qnt` | `signedLength`, `recordLength`, `boundedFrame` |
| `frame_body_part_spec`, `frame_body_part_takes_what_is_missing`, `frame_body_part_capacity_spec`, `frame_body_part_holds_the_received_bytes`, `frame_body_part_never_exceeds_the_frame`, `frame_body_part_grows_geometrically`, `frame_body_part_allocates_nothing_without_bytes` | `tcp_framing_buffers_impl.qnt` (`TcpFraming.scala:119-130`) | `parsed` (the bytes taken; the capacity bounds are proven here only) |
| `tls_record_length_spec`, `tls_record_length_bounds`, `tls_record_waits_iff`, `tls_record_continues`, `tls_record_starts`, `tls_record_start_completes_iff` | `io_tls_impl.qnt` (`TlsEngineHelpers.scala:69-84`) | `hasCompleteTlsRecord` |
| `magic_matches_configuration` | `remote_framing.qnt` | `readMagicWith(_, _, true)`, `acceptedConnectionMagic` |
| `tcp_magic_setting_rejects_short` | `remote_tcp_magic_settings.qnt` | `build`, `acceptedSettingsAreLongEnough`, `rejectionNamesTheFirstShortSetting` |
| `tcp_magic_setting_takes_first_four` | `remote_tcp_magic_settings.qnt` | `build` (`magicOf`), `acceptedCoversSettings` |
| `first_occurrence_loop_spec`, `tcp_magic_first_occurrence` | `remote_tcp_magic_settings.qnt` | `build` (`keepFirst`), `acceptedIsDistinct`, `acceptedInFirstOccurrenceOrder` |
| `le_word_round_trip` | `remote_envelope.qnt` | `word32` / `read32`, `fixedHeaderPreserved` |
| `le_word_encode_spec`, `le_word_decode_spec`, `read_word_spec`, `word_from_digits`, `uid_from_digits`, `fixed_header_decode_spec`, `fixed_header_round_trip` | `remote_envelope.qnt` | `encodeFixed` / `readFixed`, `fixedHeaderPreserved` |
| `fixed_header_rejects_short` | `remote_envelope.qnt` | `readableFixed`, `fixedHeaderAdmitted` |
| `fixed_header_rejects_newer_version` | `remote_envelope.qnt` | `readableFixed` (`highestVersion`), `fixedHeaderAdmitted` |
| `compressed_tag_round_trip` | `remote_envelope.qnt` | `compressedTag`, `isCompressed`, `compressedIndex` |
| `wire_type_round_trip`, `wire_type_from_bits_total` | `remote_envelope.qnt` | `lengthDelimited`, `varint` (wire keys) |
| `proto_key_decode_spec`, `delimited_length_width` | `remote_envelope.qnt` | `validPayload` (field keys and lengths) |
| `varint_loop_progress`, `varint_decode_progress` | `remote_envelope.qnt` | `readableBody`, `payloadAdmitted` |
| `scalar_progress`, `group_step_progress`, `group_end_in_input`, `group_key_rejects_beyond_depth`, `group_key_rejects_unmatched_end` | `remote_envelope.qnt` | `validPayload`, `payloadAdmitted` (unknown fields skipped) |
| `control_manifest_round_trip`, `control_manifest_required_keys`, `control_manifest_unique_destination` | `remote_envelope.qnt` | `requiredOuter`, `validPayload` (manifests `a`, `d`-`i`) |
| `timers_follow_phase` | `remote_handshake.qnt` | `timersMatchLanePhase` |
| `first_pull_from_start_only` | `remote_handshake.qnt` | `firstPull`, `beginsWithRequest` |
| `peer_known_completes_waiting_lane` | `remote_handshake.qnt` | `completeLane`, `timersMatchLanePhase` |
| `deadline_only_while_armed` | `remote_handshake.qnt` | `timeoutWith(true)`, `terminalLaneClean` |
| `callback_deadline_order`, `callback_return_priority` | `remote_handshake.qnt` | `timeout`, `reentrantPull`, `finishCallback`, `deadlineSettlesAtReturn` |
| `user_input_disposition` | `remote_handshake.qnt` | `sendUser`, `acceptProbedInput`, `probedInputWaitsForPull` |
| `stopped_lane_ends` | `remote_handshake.qnt` | `cancelLane`, `terminalLaneClean` |
| `completion_requires_peer_and_destination` | `remote_handshake.qnt` | `receiveWith(_, _, true)`, `canonicalDestination` |
| `inbound_delivery_iff_registered_and_not_quarantined`, `inbound_delivery_unknown_iff_unregistered`, `inbound_delivery_quarantined_iff`, `inbound_delivery_is_delivered_iff` | `remote_association_contract.qnt` | `inboundMessage`, `deliversExactlyKnownUids`, `unregisteredUidIsUnknown`, `uidStaysWithItsOwner` |
| `liveness_probe_interval_max`, `liveness_probe_only_on_control` | `remote_handshake.qnt` | `livenessInterval`, `livenessEnabled`, `livenessSettingsTest` |
| `renews_only_on_replacement` | `remote_handshake.qnt` | `replacesPeer`, `renewsOnlyOnReplacement` |
| `response_records_use` | `remote_handshake.qnt` | `receiveTouching(_, _, _, true)`, `responseRenews` |
| `next_version_cyclic` | `remote_compression.qnt` | `nextVersion`, `cyclicVersions` |
| `promote_keeps_window` | `remote_compression.qnt` | `promote(_, retain, true)`, `tableWindow`, `cyclicVersions` |
| `confirm_without_advertisement_keeps_tables`, `confirm_other_version_keeps_tables`, `confirm_next_version_promotes` | `remote_compression.qnt` | `confirmWith` |
| `select_loop_matches`, `select_matches_version` | `remote_compression.qnt` | `selectTable`, `lookupMatchesTable` |
| `lookup_within_table` | `remote_compression.qnt` | `decompress(_, _, true)`, `lookupMatchesTable` |
| `bucket_within_width`, `bucket_at_1024_is_mathematical_remainder` | `remote_compression.qnt` | `bucket`, `bucketBoundsTest` |
| `seq_no_next_strictly_monotonic`, `seq_no_next_none_at_max` | `remote_system_message.qnt` | `offerWith` (`seq = d.highest + 1`) |
| `try_allocate_rejects_full_window`, `try_allocate_preserves_within_capacity` | `remote_system_message.qnt` | `offerWith`, `withinCapacity` |
| `apply_reply_releases_only_prefix`, `apply_reply_preserves_within_capacity` | `remote_system_message.qnt` | `prefix`, `completeReplyWith`, `replyReleasesOnlyPrefix` |
| `receipt_decision_in_order_and_duplicate_suppression`, `receipt_decision_suppresses_duplicates` | `remote_system_message.qnt` | `receiveWith`, `receiptIsInOrder` |
| `clear_resets_window_and_counts_discarded`, `clear_incarnation_and_uid_guards`, `delivery_phase_draining_and_stopped` | `remote_system_message.qnt` | `clearQueues`, `clearDelivery`, `admittedFromPeer`, `upstreamFinished` |
| `removed_parks_no_inbound` | `remote_quarantine.qnt` | `deferInboundWith(_, false)`, `removedInstanceParksNoInbound` |
| `live_parks_inbound_only_into_empty_slot` | `remote_quarantine.qnt` | `deferInbound` (`frame == NoFrame`, `streams != Removed`) |
| `quarantined_notice_publishes_iff_exact_target`, `quarantined_notice_ignores_mismatch`, `quarantined_notice_should_publish_spec` | `remote_quarantine.qnt` | `receiveQuarantinedNotice`, `inboundQuarantinedTargetMatches` |
| `deployment_admitted_iff`, `deployment_not_registered_iff`, `deployment_not_allowed_iff` | `remote_daemon_msg_create_contract.qnt` | `handled`, `isAllowed`, `createsOnlyAllowedClasses` |
| `argument_layout_serializer_ids_iff`, `argument_layout_class_names_iff`, `argument_layout_uneven_iff` | `remote_daemon_msg_create_contract.qnt` | `lengthsAgree`, `createsWithEveryArgument` |
| `restart_window_new_spec` | `remote_restart_counter_contract.qnt` (`RestartCounter.scala:26-61`) | `initWith` |
| `restart_window_within_deadline_increments` | `remote_restart_counter_contract.qnt` (`RestartCounter.scala:26-61`) | `restart`, `plusOne`, `countIsTheIntOfTheRestartsInTheWindow` |
| `restart_window_expired_resets_to_one` | `remote_restart_counter_contract.qnt` (`RestartCounter.scala:26-61`) | `restart`, `restartAfterTheWindowCountsOne` |
| `restart_window_allowed_matches_limit` | `remote_restart_counter_contract.qnt` (`RestartCounter.scala:26-61`) | `allowedMatchesLimit` |
| `restart_window_wraps_and_allows_after_int_max` | `remote_restart_counter_contract.qnt` (`RestartCounter.scala:26-61`) | `restartAfterIntMaxIsAllowedAgainTest` |
| `instrument_id_new_spec` | `remote_instruments.qnt` | `IDS` (identifiers `0` to `31`) |
| `metadata_entry_from_word_spec`, `metadata_entry_round_trip`, `metadata_entry_data_end_spec` | `remote_instruments.qnt` | `send`, `receive` (`intact`), `metadataReachesItsReader` |
| `entry_match_decide_spec` | `remote_instruments.qnt` | `receive`, `metadataReachesItsReader` |
| `owed_acks_after_ack_none_iff`, `owed_acks_after_ack_some` | `remote_flush_on_shutdown_contract.qnt` | `ack`, `flushedMeansAcknowledged` |
| `firing_verdict_stale_iff`, `firing_verdict_last_iff`, `firing_verdict_repeats_iff` | `remote_timer_contract.qnt` | `handle`, `noScheduleRunsAfterItWasGivenUp`, `singleShotTimerFreesItsKey` |
| `heartbeat_interval_verdict_spec`, `heartbeat_interval_excluded_iff`, `heartbeat_interval_warns_iff`, `heartbeat_interval_recorded_iff`, `warning_limit_bounds`, `heartbeat_interval_short_pause_always_warns` | `remote_failure_detector_registry_contract.qnt` (`PhiAccrualFailureDetector.scala:152-180`) | `recordedBy`, `warningsOf`, `warnsOfEveryLongRecordedInterval` |
| `class_standing_is_allowed_iff` | `remote_protobuf_serializer_contract.qnt` | `isAllowed` |
| `parse_verdict_parses_iff`, `parse_verdict_not_allowed_iff`, `parse_verdict_no_parser_iff`, `parse_verdict_no_manifest_iff`, `parse_verdict_unknown_class_iff` | `remote_protobuf_serializer_contract.qnt` | `readWith`, `readNamed`, `parsersReadOnlyAllowedClasses`, `onlyStrangersAreRefused` |
| `throwable_verdict_rebuilt_iff`, `throwable_verdict_rebuilt_with_cause_iff`, `throwable_verdict_replaced_under_no_name_iff`, `throwable_verdict_replaced_under_its_name_iff` | `remote_throwable_contract.qnt`, `remote_serializer_fallback_contract.qnt` (`ThrowableSupport.scala:72-110`) | `rebuiltFrom`, `replacedBy`, `onlyBoundClassesAreRebuilt`, `replacementsHideUnboundClasses`, `receivedAs`, `onlyJavaHidesTheName` |
| `setting_bound_admits_iff` | none (`ArterySettings.scala:49-296`) | the checks of the settings have no state |
| `path_hash_us_ascii_spec`, `path_hash_with_spec`, `path_hash_with_injective`, `path_hash_with_separates_ascii`, `path_hash_matches_java` | none (`Unsafe.java:111-145`) | the hash of a path has no state between two lookups |
| `hit_sampler_mask_for_rate_spec`, `hit_sampler_mask_boundaries`, `hit_sampler_rate_per_second_spec`, `hit_sampler_should_record_disabled`, `hit_sampler_should_record_unmasked`, `hit_sampler_on_tick_spec`, `hit_sampler_record_message_disabled`, `hit_sampler_record_message_spec` | `remote_compression_sampling_contract.qnt` (`Codecs.scala:396-400,491,580-595`) | `maskForRate`, `recordMessage`, `tick`, `disabledNeverRecords` |
| `idle_association_at`, `idle_association_on_tick_total`, `idle_association_on_tick_quarantine_iff`, `idle_association_on_tick_stop_iff`, `idle_association_stops_without_uid_iff`, `idle_association_is_removable_iff` | `outbound_timers_boundary.qnt` | `idleTicked` (`Age`), `quarantineStops` |
-/
import RemoteDomain.Types
import RemoteDomain.Funs

namespace RemoteDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_domain

abbrev StreamId := framing.stream_id.StreamId
abbrev FrameLimits := framing.frame_limits.FrameLimits
abbrev FrameLength := framing.frame_length.FrameLength
abbrev TcpMagic := framing.tcp_magic.TcpMagic
abbrev ControlManifest := envelope_header.control_manifest.ControlManifest
abbrev HandshakePhase := handshake.handshake_phase.HandshakePhase
abbrev HandshakeKind := handshake.handshake_kind.HandshakeKind
abbrev TableVersion := compression_table.table_version.TableVersion
abbrev InboundTableVersions := compression_table.inbound_table_versions.InboundTableVersions
abbrev QuarantineStreamState := quarantine.quarantine_stream_state.QuarantineStreamState
abbrev ResolvedReference := resolved_reference.ResolvedReference
abbrev PathHash := path_hash.PathHash
abbrev QuarantinedNoticeDecision := quarantine.quarantined_notice_decision.QuarantinedNoticeDecision
abbrev WireType := envelope_header.wire_type.WireType
abbrev TableSlot := compression_table.table_slot.TableSlot
abbrev SketchDimensions := compression_table.sketch_dimensions.SketchDimensions
abbrev HeavyHitterCapacity := compression_table.heavy_hitter_capacity.HeavyHitterCapacity
abbrev HitSampler := compression_table.hit_sampler.HitSampler
abbrev SeqNo := system_message.seq_no.SeqNo
abbrev ReplyKind := system_message.reply_kind.ReplyKind
abbrev DeliveryPhase := system_message.delivery_phase.DeliveryPhase
abbrev ReceiptDecision := system_message.receipt_decision.ReceiptDecision
abbrev DeliveryWindow := system_message.delivery_window.DeliveryWindow
abbrev RestartWindow := restart_window.RestartWindow

-- ============================================================================
-- 1. Framing (`remote_framing.qnt`)
-- ============================================================================

/- Informal: each stream writes the byte that reads back as itself. -/
theorem stream_id_round_trip (s : StreamId) :
    ∃ b, framing.stream_id.StreamId.to_byte s = ok b ∧
      framing.stream_id.StreamId.from_byte b = ok (some s) := by
  cases s <;> exact ⟨_, rfl, rfl⟩

/- Informal: the three literal arms are the only ones that return `some`. -/
theorem unknown_stream_rejected (b : U8) (h1 : b.val ≠ 1) (h2 : b.val ≠ 2) (h3 : b.val ≠ 3) :
    framing.stream_id.StreamId.from_byte b = ok none := by
  unfold framing.stream_id.StreamId.from_byte
  split
  · exact absurd rfl h1
  · exact absurd rfl h2
  · exact absurd rfl h3
  · rfl

/- Informal: `limit_for` matches on the stream; only `Large` takes the large maximum. -/
theorem large_limit_only_for_large_stream (limits : FrameLimits) :
    framing.frame_limits.FrameLimits.limit_for limits .Large = ok limits.maximum_large_frame_size ∧
      framing.frame_limits.FrameLimits.limit_for limits .Ordinary = ok limits.maximum_frame_size ∧
      framing.frame_limits.FrameLimits.limit_for limits .Control = ok limits.maximum_frame_size := by
  simp [framing.frame_limits.FrameLimits.limit_for]

/- Informal: each accepted chunk transfers its byte count from remaining capacity to envelope
length. The sum is preserved even when the chunk exhausts the remaining space. -/
theorem envelope_capacity_conserved (room bytes : Usize) (size limit : Nat)
    (fits : bytes.val ≤ room.val) (total : size + room.val = limit) :
    framing.frame_limits.FrameLimits.remaining_after (some room) bytes ⦃ r =>
      ∃ left, r = some left ∧ size + bytes.val + left.val = limit ⦄ := by
  unfold framing.frame_limits.FrameLimits.remaining_after
  simp only [UScalar.le_equiv, fits, ↓reduceIte]
  step with UScalar.sub_spec as ⟨left, hleft, _⟩
  exact ⟨left, rfl, by scalar_tac⟩

/- Informal: writing exactly the available capacity succeeds with a zero remainder. -/
theorem envelope_exact_limit_accepted (room : Usize) :
    framing.frame_limits.FrameLimits.remaining_after (some room) room ⦃ r => r = some 0#usize ⦄ := by
  apply WP.spec_mono (envelope_capacity_conserved room room 0 room.val (by rfl) (by simp))
  rintro r ⟨left, rfl, hleft⟩
  congr 1
  scalar_tac

/- Informal: a write that exceeds the available space is rejected before subtracting its size. -/
theorem envelope_oversize_rejected (room bytes : Usize) (h : room.val < bytes.val) :
    framing.frame_limits.FrameLimits.remaining_after (some room) bytes = ok none := by
  simp [framing.frame_limits.FrameLimits.remaining_after, Nat.not_le.mpr h]

/- Informal: rejection is an absorbing state, including for a later zero-byte chunk. -/
theorem rejected_envelope_stays_rejected (bytes : Usize) :
    framing.frame_limits.FrameLimits.remaining_after none bytes = ok none := by rfl

/- Informal: the sign byte is checked first; past it every partial sum stays below `2^31`, and
an accepted length passed `value ≤ limit`. -/
theorem frame_length_decode_spec (bytes : Array U8 4#usize) (limit : U32) :
    framing.frame_length.FrameLength.decode bytes limit ⦃ r =>
      (∀ l, r = .Ok l → l.value.val ≤ limit.val) ∧
      (128 ≤ (bytes.val[3]'(by scalar_tac)).val → r = .Err .Negative) ⦄ := by
  unfold framing.frame_length.FrameLength.decode
  step as ⟨ i, hi ⟩
  split
  · simp
  · rename_i hlt
    step*

theorem frame_length_decodes_little_endian (bytes : Array U8 4#usize) (limit : U32)
    (hSign : (bytes.val[3]'(by scalar_tac)).val < 128) :
    let size := (bytes.val[0]'(by scalar_tac)).val + 256 * (bytes.val[1]'(by scalar_tac)).val +
      65536 * (bytes.val[2]'(by scalar_tac)).val + 16777216 * (bytes.val[3]'(by scalar_tac)).val
    framing.frame_length.FrameLength.decode bytes limit ⦃ r =>
      (∀ l, r = .Ok l → l.value.val = size) ∧ ((∃ l, r = .Ok l) ↔ size ≤ limit.val) ⦄ := by
  dsimp
  unfold framing.frame_length.FrameLength.decode
  step as ⟨ i, hi ⟩
  have hNonnegative : ¬ (i ≥ 128#u8) := by scalar_tac
  simp only [hNonnegative, ↓reduceIte]
  repeat step
  split <;> simp [UScalar.cast_val_eq, *] <;> scalar_tac

theorem ok_of_spec {α : Type} {r : Result α} {p : α → Prop} (h : r ⦃ v => p v ⦄) :
    ∃ v, r = ok v ∧ p v := by
  cases r with
  | ret v => exact ⟨v, rfl, (WP.spec_ok v).mp h⟩
  | vis e k => exact ((WP.spec_vis e k).mp h).elim
  | div => exact (WP.spec_div.mp h).elim

/-- The bytes of a body that are in the buffer after a read: what was there, and of the bytes at hand as many as
the frame still misses (`TcpFraming.scala:119-130`). -/
def bodyReceived (declared buffered available : Nat) : Nat :=
  buffered + min available (declared - buffered)

private theorem usize_saturating_sub_val (x y : Usize) :
    (core.num.Usize.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.Usize.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- Informal: the function has no failing input. The read takes the bytes at hand up to the end of the frame. A
buffer that holds the result is kept; any other becomes twice as large up to the frame, or as large as the bytes
need. Twice the capacity is the unbounded product, so no capacity near `usize::MAX` wraps. -/
theorem frame_body_part_spec (declared buffered capacity available : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared buffered capacity available ⦃ part =>
      part.taken.val = min available.val (declared.val - buffered.val) ∧
        part.capacity.val =
          if bodyReceived declared buffered available ≤ capacity.val then capacity.val
          else max (bodyReceived declared buffered available) (min declared.val (2 * capacity.val)) ⦄ := by
  unfold framing.frame_body_part.FrameBodyPart.next bodyReceived
  have hmissing := usize_saturating_sub_val declared buffered
  simp only [lift, bind_ok]
  generalize core.num.Usize.saturating_sub declared buffered = missing at hmissing ⊢
  obtain ⟨taken, htaken, hchoice⟩ : ∃ taken : Usize, taken.val = min available.val missing.val ∧
      (if available < missing then ok available else ok missing) = ok taken := by
    by_cases h : available < missing
    · exact ⟨available, by scalar_tac, by simp only [h, ↓reduceIte]⟩
    · exact ⟨missing, by scalar_tac, by simp only [h, ↓reduceIte]⟩
  simp only [hchoice, bind_ok]
  have hsum : buffered.val + taken.val ≤ Usize.max := by scalar_tac
  step as ⟨received, hreceived⟩
  by_cases hfits : received ≤ capacity
  · have hroom : buffered.val + min available.val (declared.val - buffered.val) ≤ capacity.val := by scalar_tac
    simp only [hfits, hroom, ↓reduceIte, WP.spec_ok]
    exact ⟨by scalar_tac, trivial⟩
  · have hroom : ¬ buffered.val + min available.val (declared.val - buffered.val) ≤ capacity.val := by scalar_tac
    simp only [hfits, hroom, ↓reduceIte]
    step as ⟨half, hhalf⟩
    by_cases hlarge : capacity > half
    · simp only [hlarge, ↓reduceIte, bind_ok]
      split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨by scalar_tac, by scalar_tac⟩
    · simp only [hlarge, ↓reduceIte]
      have hproduct : capacity.val * 2 ≤ Usize.max := by scalar_tac
      step as ⟨doubled, hdoubled⟩
      split_ifs <;> simp only [WP.spec_ok] <;> exact ⟨by scalar_tac, by scalar_tac⟩

/- Informal: no byte behind the frame is taken, for every state of the buffer. -/
theorem frame_body_part_takes_what_is_missing (declared buffered capacity available : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared buffered capacity available ⦃ part =>
      part.taken.val = min available.val (declared.val - buffered.val) ⦄ := by
  apply WP.spec_mono (frame_body_part_spec declared buffered capacity available)
  exact fun _ h => h.1

/- Informal: the capacity is kept or doubled up to the frame, and always holds the bytes. -/
theorem frame_body_part_capacity_spec (declared buffered capacity available : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared buffered capacity available ⦃ part =>
      part.capacity.val =
        if bodyReceived declared buffered available ≤ capacity.val then capacity.val
        else max (bodyReceived declared buffered available) (min declared.val (2 * capacity.val)) ⦄ := by
  apply WP.spec_mono (frame_body_part_spec declared buffered capacity available)
  exact fun _ h => h.2

/- Informal: the buffer has room for what it holds and for what is taken, and it never shrinks. So the caller's
`capacity - buffered` does not underflow, and adding the taken bytes does not allocate again. -/
theorem frame_body_part_holds_the_received_bytes (declared buffered capacity available : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared buffered capacity available ⦃ part =>
      buffered.val + part.taken.val ≤ part.capacity.val ∧ capacity.val ≤ part.capacity.val ⦄ := by
  apply WP.spec_mono (frame_body_part_spec declared buffered capacity available)
  rintro part ⟨htaken, hcapacity⟩
  unfold bodyReceived at hcapacity
  split_ifs at hcapacity <;> constructor <;> scalar_tac

/- Informal: a peer that declares a length cannot make the buffer larger than the frame. Only a buffer that was
larger before stays so. -/
theorem frame_body_part_never_exceeds_the_frame (declared buffered capacity available : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared buffered capacity available ⦃ part =>
      part.capacity.val ≤ max capacity.val (max buffered.val declared.val) ⦄ := by
  apply WP.spec_mono (frame_body_part_spec declared buffered capacity available)
  rintro part ⟨_, hcapacity⟩
  unfold bodyReceived at hcapacity
  split_ifs at hcapacity <;> scalar_tac

/- Informal: a buffer that grows is at least doubled or reaches the frame, so the copies of a body in many chunks
stay linear in its length; and it is at most doubled unless the bytes at hand need more, so the memory follows the
bytes that arrived and not the declared length. -/
theorem frame_body_part_grows_geometrically (declared buffered capacity available : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared buffered capacity available ⦃ part =>
      (part.capacity.val = capacity.val ∨ min declared.val (2 * capacity.val) ≤ part.capacity.val) ∧
        part.capacity.val ≤ max (buffered.val + part.taken.val) (2 * capacity.val) ⦄ := by
  apply WP.spec_mono (frame_body_part_spec declared buffered capacity available)
  rintro part ⟨htaken, hcapacity⟩
  unfold bodyReceived at hcapacity
  split_ifs at hcapacity
  · exact ⟨Or.inl hcapacity, by scalar_tac⟩
  · exact ⟨Or.inr (by scalar_tac), by scalar_tac⟩

/- Informal: a declared length alone allocates nothing, for every length. -/
theorem frame_body_part_allocates_nothing_without_bytes (declared : Usize) :
    framing.frame_body_part.FrameBodyPart.next declared 0#usize 0#usize 0#usize ⦃ part =>
      part.taken.val = 0 ∧ part.capacity.val = 0 ⦄ := by
  apply WP.spec_mono (frame_body_part_spec declared 0#usize 0#usize 0#usize)
  rintro part ⟨htaken, hcapacity⟩
  unfold bodyReceived at hcapacity
  split_ifs at hcapacity <;> constructor <;> scalar_tac

/- Informal: the accessors answer the two decisions. -/
theorem frame_body_part_accessors (part : framing.frame_body_part.FrameBodyPart) :
    framing.frame_body_part.FrameBodyPart.impl.taken part = ok part.taken ∧
      framing.frame_body_part.FrameBodyPart.impl.capacity part = ok part.capacity := ⟨rfl, rfl⟩

/-- The length of a whole record whose length field is `length` (`TlsEngineHelpers.scala:79-80`). -/
def tlsFrameLength (length : Array U8 2#usize) : Nat :=
  256 * (length.val[0]'(by scalar_tac)).val + (length.val[1]'(by scalar_tac)).val + 5

/- Informal: the length field is big-endian, and the header is not part of it. -/
theorem tls_record_length_spec (length : Array U8 2#usize) :
    framing.tls_record_part.TlsRecordPart.record_length length ⦃ r => r.val = tlsFrameLength length ⦄ := by
  unfold framing.tls_record_part.TlsRecordPart.record_length tlsFrameLength
    framing.tls_record_part.TlsRecordPart.HEADER
  step*

/- Informal: a record without a body is its header, and the longest one has a body of 65535 bytes. -/
theorem tls_record_length_bounds (length : Array U8 2#usize) :
    5 ≤ tlsFrameLength length ∧ tlsFrameLength length ≤ 65540 := by
  unfold tlsFrameLength
  constructor <;> scalar_tac

/- Informal: within a record the header does not count. As much as there is of the record is taken, and what was
to come is what is taken and what is still to come. -/
theorem tls_record_continues (left available : Usize) (length : Option (Array U8 2#usize))
    (h : 0 < left.val) :
    framing.tls_record_part.TlsRecordPart.next left length available ⦃ r =>
      ∃ part, r = some part ∧ part.taken.val = min left.val available.val ∧
        part.taken.val + part.left.val = left.val ⦄ := by
  unfold framing.tls_record_part.TlsRecordPart.next
  have hleft : left > 0#usize := by scalar_tac
  simp only [hleft, ↓reduceIte]
  by_cases hfit : left ≤ available
  · simp only [hfit, ↓reduceIte, bind_ok]
    step as ⟨rest, hrest⟩
    exact ⟨_, rfl, by simp only []; scalar_tac, by simp only []; scalar_tac⟩
  · simp only [hfit, ↓reduceIte, bind_ok]
    step as ⟨rest, hrest⟩
    exact ⟨_, rfl, by simp only []; scalar_tac, by simp only []; scalar_tac⟩

/- Informal: a record that begins is as long as its header says, for every length field and every amount of bytes
at hand (`TlsEngineHelpers.scala:79-81`). -/
theorem tls_record_starts (available : Usize) (field : Array U8 2#usize) :
    framing.tls_record_part.TlsRecordPart.next 0#usize (some field) available ⦃ r =>
      ∃ part, r = some part ∧ part.taken.val = min (tlsFrameLength field) available.val ∧
        part.taken.val + part.left.val = tlsFrameLength field ⦄ := by
  unfold framing.tls_record_part.TlsRecordPart.next
  have hzero : ¬ (0#usize > 0#usize) := by scalar_tac
  simp only [hzero, ↓reduceIte]
  obtain ⟨whole, hwhole, hlength⟩ := ok_of_spec (tls_record_length_spec field)
  simp only [hwhole, bind_ok]
  by_cases hfit : whole ≤ available
  · simp only [hfit, ↓reduceIte, bind_ok]
    step as ⟨rest, hrest⟩
    exact ⟨_, rfl, by simp only []; scalar_tac, by simp only []; scalar_tac⟩
  · simp only [hfit, ↓reduceIte, bind_ok]
    step as ⟨rest, hrest⟩
    exact ⟨_, rfl, by simp only []; scalar_tac, by simp only []; scalar_tac⟩

/- Informal: nothing is taken exactly when a record would begin and its header is not complete
(`TlsEngineHelpers.scala:71`). -/
theorem tls_record_waits_iff (left available : Usize) (length : Option (Array U8 2#usize)) :
    framing.tls_record_part.TlsRecordPart.next left length available = ok none ↔
      left.val = 0 ∧ length = none := by
  constructor
  · intro h
    by_cases hleft : left.val = 0
    · refine ⟨hleft, ?_⟩
      cases length with
      | none => rfl
      | some field =>
        have hzero : left = 0#usize := by scalar_tac
        subst hzero
        obtain ⟨r, hr, part, hpart, _⟩ := ok_of_spec (tls_record_starts available field)
        rw [hr, hpart] at h
        simp at h
    · obtain ⟨r, hr, part, hpart, _⟩ := ok_of_spec (tls_record_continues left available length (by scalar_tac))
      rw [hr, hpart] at h
      simp at h
  · rintro ⟨hleft, rfl⟩
    unfold framing.tls_record_part.TlsRecordPart.next
    have hnot : ¬ (left > 0#usize) := by scalar_tac
    simp only [hnot, ↓reduceIte]

/- Informal: nothing of a new record is still to come exactly when all of it is at hand, which is Pekko's
`remaining >= frameLength` (`TlsEngineHelpers.scala:81`). -/
theorem tls_record_start_completes_iff (available : Usize) (field : Array U8 2#usize) :
    framing.tls_record_part.TlsRecordPart.next 0#usize (some field) available ⦃ r =>
      ∃ part, r = some part ∧ (part.left.val = 0 ↔ tlsFrameLength field ≤ available.val) ⦄ := by
  apply WP.spec_mono (tls_record_starts available field)
  rintro r ⟨part, rfl, htaken, hsum⟩
  exact ⟨part, rfl, by constructor <;> intro _ <;> scalar_tac⟩

/- Informal: induction on the entries left; the loop answers `true` only at a matching entry. -/
theorem magic_loop_finds_configured (m : TcpMagic) (accepted : Slice TcpMagic) :
    ∀ (n : Nat) (index : Usize), accepted.length - index.val = n →
      framing.tcp_magic.TcpMagic.is_accepted_by_loop m accepted index ⦃ found =>
        found = true → ∃ (i : Nat) (x : TcpMagic), accepted.val[i]? = some x ∧ x.word = m.word ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [framing.tcp_magic.TcpMagic.is_accepted_by_loop]
    have hnot : ¬ (index < Slice.len accepted) := by scalar_tac
    simp [hnot]
  | succ k ih =>
    intro index hn
    rw [framing.tcp_magic.TcpMagic.is_accepted_by_loop]
    have hlt : index < Slice.len accepted := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ tm, htm ⟩
    split
    · simp only [WP.spec_ok]
      intro _
      refine ⟨index.val, tm, ?_, ?_⟩
      · rw [htm]
        exact List.getElem?_eq_getElem _
      · assumption
    · step as ⟨ index1, hindex1 ⟩
      exact ih index1 (by scalar_tac)

/- Informal: the loop starts at index 0. -/
theorem magic_accepted_is_configured (m : TcpMagic) (accepted : Slice TcpMagic) :
    framing.tcp_magic.TcpMagic.is_accepted_by m accepted ⦃ found =>
      found = true → ∃ (i : Nat) (x : TcpMagic), accepted.val[i]? = some x ∧ x.word = m.word ⦄ := by
  unfold framing.tcp_magic.TcpMagic.is_accepted_by
  exact magic_loop_finds_configured m accepted (accepted.length - (0#usize).val) 0#usize rfl

theorem magic_loop_accepts_configured (m : TcpMagic) (accepted : Slice TcpMagic)
    (j : Nat) (x : TcpMagic) (hj : accepted.val[j]? = some x) (hw : x.word = m.word) :
    ∀ (n : Nat) (index : Usize), accepted.length - index.val = n → index.val ≤ j →
      framing.tcp_magic.TcpMagic.is_accepted_by_loop m accepted index ⦃ found => found = true ⦄ := by
  obtain ⟨hjBounds, hjValue⟩ := List.getElem?_eq_some_iff.mp hj
  intro n
  induction n with
  | zero =>
    intro index hn hindex
    have : False := by scalar_tac
    contradiction
  | succ k ih =>
    intro index hn hindex
    rw [framing.tcp_magic.TcpMagic.is_accepted_by_loop]
    have hlt : index < Slice.len accepted := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ tm, htm ⟩
    split
    · simp
    · rename_i hDifferent
      have hBefore : index.val < j := by
        by_contra! h
        have hEq : index.val = j := Nat.le_antisymm hindex h
        apply hDifferent
        rw [htm]
        simpa [hEq, hjValue] using hw
      step as ⟨ index1, hindex1 ⟩
      exact ih index1 (by scalar_tac) (by scalar_tac)

theorem configured_magic_is_accepted (m : TcpMagic) (accepted : Slice TcpMagic)
    (i : Nat) (x : TcpMagic) (hi : accepted.val[i]? = some x) (hw : x.word = m.word) :
    framing.tcp_magic.TcpMagic.is_accepted_by m accepted ⦃ found => found = true ⦄ := by
  unfold framing.tcp_magic.TcpMagic.is_accepted_by
  exact magic_loop_accepts_configured m accepted i x hi hw _ 0#usize rfl (by simp)

theorem magic_matches_configuration (m : TcpMagic) (accepted : Slice TcpMagic) :
    framing.tcp_magic.TcpMagic.is_accepted_by m accepted ⦃ found =>
      found = true ↔ ∃ (i : Nat) (x : TcpMagic), accepted.val[i]? = some x ∧ x.word = m.word ⦄ := by
  by_cases h : ∃ (i : Nat) (x : TcpMagic), accepted.val[i]? = some x ∧ x.word = m.word
  · obtain ⟨i, x, hi, hw⟩ := h
    apply WP.spec_mono (configured_magic_is_accepted m accepted i x hi hw)
    intro found hf
    exact ⟨fun _ => ⟨i, x, hi, hw⟩, fun _ => hf⟩
  · apply WP.spec_mono (magic_accepted_is_configured m accepted)
    intro found hf
    exact ⟨hf, fun hm => False.elim (h hm)⟩

/- Informal: the length check comes first, so a setting of fewer than four bytes yields no magic. -/
theorem tcp_magic_setting_rejects_short (bytes : Slice U8) (h : bytes.length < 4) :
    framing.tcp_magic.TcpMagic.from_setting bytes = ok none := by
  unfold framing.tcp_magic.TcpMagic.from_setting
  have hlt : Slice.len bytes < framing.tcp_magic.TcpMagic.LENGTH := by
    simp [framing.tcp_magic.TcpMagic.LENGTH]
    scalar_tac
  simp [hlt]

/- Informal: past the length check, the magic's word is the little-endian sum of the first four
   bytes, so every byte after the fourth is dropped. -/
theorem tcp_magic_setting_takes_first_four (bytes : Slice U8) (h : 4 ≤ bytes.length) :
    framing.tcp_magic.TcpMagic.from_setting bytes ⦃ r => ∃ m : TcpMagic, r = some m ∧
      m.word.val = (bytes.val[0]'(by scalar_tac)).val + 256 * (bytes.val[1]'(by scalar_tac)).val +
        65536 * (bytes.val[2]'(by scalar_tac)).val + 16777216 * (bytes.val[3]'(by scalar_tac)).val ⦄ := by
  unfold framing.tcp_magic.TcpMagic.from_setting
  have hnot : ¬ (Slice.len bytes < framing.tcp_magic.TcpMagic.LENGTH) := by
    simp [framing.tcp_magic.TcpMagic.LENGTH]
    scalar_tac
  simp only [hnot, ↓reduceIte]
  step*
  unfold framing.tcp_magic.TcpMagic.new
  step*
  simp [UScalar.cast_val_eq, *] at *
  scalar_tac

/- Informal: induction on the entries left before `index`; the loop answers `true` exactly when no
   entry in `earlier..index` carries `word`. -/
theorem first_occurrence_loop_spec (values : Slice TcpMagic) (index : Usize) (word : U32)
    (hindex : index.val ≤ values.length) :
    ∀ (n : Nat) (earlier : Usize), index.val - earlier.val = n →
      framing.tcp_magic.TcpMagic.is_first_occurrence_loop values index word earlier ⦃ r =>
        r = true ↔ ∀ (k : Nat) (x : TcpMagic), earlier.val ≤ k → k < index.val →
          values.val[k]? = some x → x.word ≠ word ⦄ := by
  intro n
  induction n with
  | zero =>
    intro earlier hn
    rw [framing.tcp_magic.TcpMagic.is_first_occurrence_loop]
    have hnot : ¬ (earlier < index) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, true_iff]
    intro k x hk hlt _
    exfalso
    scalar_tac
  | succ m ih =>
    intro earlier hn
    rw [framing.tcp_magic.TcpMagic.is_first_occurrence_loop]
    have hlt : earlier < index := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ tm, htm ⟩
    have hat : values.val[earlier.val]? = some tm := by
      rw [htm]
      exact List.getElem?_eq_getElem _
    split
    · rename_i hsame
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      intro hall
      exact hall earlier.val tm (Nat.le_refl _) (by scalar_tac) hat hsame
    · rename_i hdiff
      step as ⟨ earlier1, hearlier1 ⟩
      apply WP.spec_mono (ih earlier1 (by scalar_tac))
      intro r hr
      rw [hr]
      constructor
      · intro hall k x hk hk2 hx
        by_cases hke : k = earlier.val
        · subst hke
          rw [hat] at hx
          cases hx
          exact hdiff
        · exact hall k x (by scalar_tac) hk2 hx
      · intro hall k x hk hk2 hx
        exact hall k x (by scalar_tac) hk2 hx

/- Informal: an index past the end is never kept; otherwise the loop scans every earlier entry for
   the word of `values[index]`. -/
theorem tcp_magic_first_occurrence (values : Slice TcpMagic) (index : Usize) :
    framing.tcp_magic.TcpMagic.is_first_occurrence values index ⦃ r =>
      r = true ↔ ∃ y : TcpMagic, values.val[index.val]? = some y ∧
        ∀ (k : Nat) (x : TcpMagic), k < index.val → values.val[k]? = some x → x.word ≠ y.word ⦄ := by
  unfold framing.tcp_magic.TcpMagic.is_first_occurrence
  by_cases hge : index ≥ Slice.len values
  · simp only [hge, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff, not_exists, not_and]
    intro y hy
    have : index.val < values.val.length := (List.getElem?_eq_some_iff.mp hy).1
    exfalso
    scalar_tac
  · simp only [hge, ↓reduceIte]
    step as ⟨ tm, htm ⟩
    have hsome : values.val[index.val]? = some tm := by
      rw [htm]
      exact List.getElem?_eq_getElem _
    apply WP.spec_mono (first_occurrence_loop_spec values index tm.word (by scalar_tac) _ 0#usize rfl)
    intro r hr
    rw [hr]
    constructor
    · intro hall
      exact ⟨tm, hsome, fun k x hk hx => hall k x (Nat.zero_le _) hk hx⟩
    · rintro ⟨y, hy, hall⟩ k x _ hk hx
      rw [hsome] at hy
      cases hy
      exact hall k x hk hx

-- ============================================================================
-- 2. Envelope header (`remote_envelope.qnt`)
-- ============================================================================

/- Informal: the four bytes are the base-256 digits of the word, so their weighted sum is the word. -/
theorem le_word_round_trip (w : U32) :
    envelope_header.le_word.LeWord.encode w ⦃ bytes =>
      envelope_header.le_word.LeWord.decode bytes ⦃ back => back = w ⦄ ⦄ := by
  unfold envelope_header.le_word.LeWord.encode
  step*
  unfold envelope_header.le_word.LeWord.decode
  step*
  simp [UScalar.cast_val_eq, *] at *
  scalar_tac

/- Informal: the length check comes first. -/
theorem fixed_header_rejects_short (bytes : Slice U8) (h : bytes.length < 28) :
    envelope_header.fixed_header.FixedHeader.decode bytes = ok (.Err .TooShort) := by
  unfold envelope_header.fixed_header.FixedHeader.decode
  have hlt : Slice.len bytes < envelope_header.fixed_header.FixedHeader.WIDTH := by
    simp [envelope_header.fixed_header.FixedHeader.WIDTH]
    scalar_tac
  simp [hlt]

/- Informal: past the length check, a version byte in `1..=127` is rejected. -/
theorem fixed_header_rejects_newer_version (bytes : Slice U8) (h : 28 ≤ bytes.length)
    (hv1 : 0 < (bytes.val[0]'(by scalar_tac)).val) (hv2 : (bytes.val[0]'(by scalar_tac)).val < 128) :
    envelope_header.fixed_header.FixedHeader.decode bytes ⦃ r => r = .Err .UnsupportedVersion ⦄ := by
  unfold envelope_header.fixed_header.FixedHeader.decode
  have hnot : ¬ (Slice.len bytes < envelope_header.fixed_header.FixedHeader.WIDTH) := by
    simp [envelope_header.fixed_header.FixedHeader.WIDTH]
    scalar_tac
  simp only [hnot, ↓reduceIte]
  step as ⟨ version, hversion ⟩
  subst hversion
  have hgt : envelope_header.fixed_header.FixedHeader.HIGHEST_VERSION.val < (bytes.val[0]'(by scalar_tac)).val := by
    simp [envelope_header.fixed_header.FixedHeader.HIGHEST_VERSION]
    scalar_tac
  simp [hgt, hv2]

/- Informal: the four encoded bytes are the base-256 digits of the word. -/
@[step]
theorem le_word_encode_spec (w : U32) :
    envelope_header.le_word.LeWord.encode w ⦃ b =>
      ∃ b0 b1 b2 b3 : U8, b = Array.make 4#usize [b0, b1, b2, b3] ∧
        b0.val = w.val % 256 ∧ b1.val = w.val / 256 % 256 ∧ b2.val = w.val / 65536 % 256 ∧
        b3.val = w.val / 16777216 % 256 ⦄ := by
  unfold envelope_header.le_word.LeWord.encode
  step*

/- Informal: the decoded word is the weighted sum of the four bytes. -/
@[step]
theorem le_word_decode_spec (b0 b1 b2 b3 : U8) :
    envelope_header.le_word.LeWord.decode (Array.make 4#usize [b0, b1, b2, b3]) ⦃ w =>
      w.val = b0.val + 256 * b1.val + 65536 * b2.val + 16777216 * b3.val ⦄ := by
  unfold envelope_header.le_word.LeWord.decode
  step*
  simp [UScalar.cast_val_eq, *] at *
  scalar_tac

/-- The little-endian word of the four bytes from `o`. -/
def leWordAt (bytes : List U8) (o : Nat) : Nat :=
  (bytes[o]!).val + 256 * (bytes[o + 1]!).val + 65536 * (bytes[o + 2]!).val + 16777216 * (bytes[o + 3]!).val

/- Informal: `read_word` decodes the four bytes from `offset`. -/
@[step]
theorem read_word_spec (bytes : Slice U8) (offset : Usize) (h : offset.val + 4 ≤ bytes.length) :
    envelope_header.fixed_header.FixedHeader.read_word bytes offset ⦃ w =>
      w.val = leWordAt bytes.val offset.val ⦄ := by
  have h0 : offset.val < bytes.val.length := by scalar_tac
  have h1 : offset.val + 1 < bytes.val.length := by scalar_tac
  have h2 : offset.val + 2 < bytes.val.length := by scalar_tac
  have h3 : offset.val + 3 < bytes.val.length := by scalar_tac
  unfold leWordAt
  rw [getElem!_pos bytes.val _ h0, getElem!_pos bytes.val _ h1, getElem!_pos bytes.val _ h2,
    getElem!_pos bytes.val _ h3]
  unfold envelope_header.fixed_header.FixedHeader.read_word
  step*

/- Informal: four bytes holding the base-256 digits of a word read back as that word. -/
theorem word_from_digits (x w : U32) (b0 b1 b2 b3 : U8)
    (h0 : b0.val = w.val % 256) (h1 : b1.val = w.val / 256 % 256) (h2 : b2.val = w.val / 65536 % 256)
    (h3 : b3.val = w.val / 16777216 % 256)
    (hx : x.val = b0.val + 256 * b1.val + 65536 * b2.val + 16777216 * b3.val) : x = w := by
  apply UScalar.val_eq_imp
  scalar_tac

/- Informal: the digits of the low and high 32-bit words of a UID read back as the UID. -/
theorem uid_from_digits (x u : U64) (lo hi : U32) (a0 a1 a2 a3 c0 c1 c2 c3 : U8)
    (hlo : lo.val = u.val % 4294967296) (hhi : hi.val = u.val / 4294967296 % 4294967296)
    (ha0 : a0.val = lo.val % 256) (ha1 : a1.val = lo.val / 256 % 256) (ha2 : a2.val = lo.val / 65536 % 256)
    (ha3 : a3.val = lo.val / 16777216 % 256)
    (hc0 : c0.val = hi.val % 256) (hc1 : c1.val = hi.val / 256 % 256) (hc2 : c2.val = hi.val / 65536 % 256)
    (hc3 : c3.val = hi.val / 16777216 % 256)
    (hx : x.val = a0.val + 256 * a1.val + 65536 * a2.val + 16777216 * a3.val +
      4294967296 * (c0.val + 256 * c1.val + 65536 * c2.val + 16777216 * c3.val)) : x = u := by
  apply UScalar.val_eq_imp
  scalar_tac

/- Informal: past the length and version checks, every field is read from its fixed offset. -/
theorem fixed_header_decode_spec (bytes : Slice U8) (hl : 28 ≤ bytes.length)
    (hv : (bytes.val[0]'(by scalar_tac)).val = 0 ∨ 128 ≤ (bytes.val[0]'(by scalar_tac)).val) :
    envelope_header.fixed_header.FixedHeader.decode bytes ⦃ r => ∃ f, r = .Ok f ∧
      f.version = bytes.val[0]'(by scalar_tac) ∧ f.flags = bytes.val[1]'(by scalar_tac) ∧
      f.actor_ref_table_version = bytes.val[2]'(by scalar_tac) ∧
      f.manifest_table_version = bytes.val[3]'(by scalar_tac) ∧
      f.origin_uid.val = leWordAt bytes.val 4 + 4294967296 * leWordAt bytes.val 8 ∧
      f.serializer.val = leWordAt bytes.val 12 ∧ f.sender_tag.val = leWordAt bytes.val 16 ∧
      f.recipient_tag.val = leWordAt bytes.val 20 ∧ f.manifest_tag.val = leWordAt bytes.val 24 ⦄ := by
  unfold envelope_header.fixed_header.FixedHeader.decode
  have hnot : ¬ (Slice.len bytes < envelope_header.fixed_header.FixedHeader.WIDTH) := by
    simp [envelope_header.fixed_header.FixedHeader.WIDTH]
    scalar_tac
  simp only [hnot, ↓reduceIte]
  step as ⟨ version, hversion ⟩
  split
  · have hhigh : ¬ (version < 128#u8) := by
      subst hversion
      simp [envelope_header.fixed_header.FixedHeader.HIGHEST_VERSION] at *
      scalar_tac
    simp only [hhigh, ↓reduceIte]
    step*
  · step*

/- Informal: `encode` writes each field at the offset `decode` reads it from, as base-256 digits,
so `decode` returns the header; the version passes the check when it is `0` or a negative `Byte`. -/
theorem fixed_header_round_trip (h : envelope_header.fixed_header.FixedHeader)
    (hv : h.version.val = 0 ∨ 128 ≤ h.version.val) :
    envelope_header.fixed_header.FixedHeader.encode h ⦃ bytes =>
      envelope_header.fixed_header.FixedHeader.decode bytes.to_slice ⦃ r => r = .Ok h ⦄ ⦄ := by
  unfold envelope_header.fixed_header.FixedHeader.encode
  step*
  apply WP.spec_mono (fixed_header_decode_spec _ (by simp) (by simpa using hv))
  intro r hr
  obtain ⟨ f, hf, h0, h1, h2, h3, h4, h5, h6, h7, h8 ⟩ := hr
  subst hf
  simp only [Array.val_to_slice, Array.make_val, leWordAt, List.getElem!_cons_succ, List.getElem!_cons_zero,
    List.getElem_cons_succ, List.getElem_cons_zero] at h0 h1 h2 h3 h4 h5 h6 h7 h8
  simp only [uid_low_post, uid_high_post, serializer_post, sender_post, recipient_post, manifest_post,
    Array.make_val, List.getElem_cons_succ, List.getElem_cons_zero] at i3_post i4_post i5_post i6_post i7_post i8_post i9_post i10_post i11_post i12_post i13_post i14_post i15_post i16_post i17_post i18_post i19_post i20_post i21_post i22_post i23_post i24_post i25_post i26_post
  have hlo : i.val = h.origin_uid.val % 4294967296 := by
    rw [i_post]
    simp [UScalar.cast_val_eq]
  have hhi : i2.val = h.origin_uid.val / 4294967296 % 4294967296 := by
    rw [i2_post]
    simp [UScalar.cast_val_eq, i1_post]
  have e4 := uid_from_digits _ _ _ _ _ _ _ _ _ _ _ _ hlo hhi uid_low_post1 uid_low_post2 uid_low_post3
    uid_low_post4 uid_high_post1 uid_high_post2 uid_high_post3 uid_high_post4
    (by rw [h4, i3_post, i4_post, i5_post, i6_post, i7_post, i8_post, i9_post, i10_post])
  have e5 := word_from_digits _ _ _ _ _ _ serializer_post1 serializer_post2 serializer_post3 serializer_post4
    (by rw [h5, i11_post, i12_post, i13_post, i14_post])
  have e6 := word_from_digits _ _ _ _ _ _ sender_post1 sender_post2 sender_post3 sender_post4
    (by rw [h6, i15_post, i16_post, i17_post, i18_post])
  have e7 := word_from_digits _ _ _ _ _ _ recipient_post1 recipient_post2 recipient_post3 recipient_post4
    (by rw [h7, i19_post, i20_post, i21_post, i22_post])
  have e8 := word_from_digits _ _ _ _ _ _ manifest_post1 manifest_post2 manifest_post3 manifest_post4
    (by rw [h8, i23_post, i24_post, i25_post, i26_post])
  cases f
  cases h
  simp only at h0 h1 h2 h3 e4 e5 e6 e7 e8
  subst h0 h1 h2 h3 e4 e5 e6 e7 e8
  rfl

/- Informal: `0xFF000000 + index` is at least `2^24`, and its low 16 bits are the index. -/
theorem compressed_tag_round_trip (index : U16) :
    envelope_header.header_tag.HeaderTag.compressed index ⦃ tag =>
      envelope_header.header_tag.HeaderTag.is_compressed tag = ok true ∧
      envelope_header.header_tag.HeaderTag.compressed_index tag ⦃ back => back = index ⦄ ⦄ := by
  unfold envelope_header.header_tag.HeaderTag.compressed
  step as ⟨ i, hi ⟩
  have hiv : i.val = index.val := by
    simp [hi, UScalar.cast_val_eq]
    scalar_tac
  have hmax : envelope_header.header_tag.HeaderTag.TYPE_MASK.val + i.val ≤ U32.max := by
    simp [envelope_header.header_tag.HeaderTag.TYPE_MASK, hiv]
    scalar_tac
  step as ⟨ tag, htag ⟩
  constructor
  · simp [envelope_header.header_tag.HeaderTag.is_compressed]
    simp [envelope_header.header_tag.HeaderTag.TYPE_MASK, UScalar.cast_val_eq, *] at *
    scalar_tac
  · unfold envelope_header.header_tag.HeaderTag.compressed_index
    step*
    apply UScalar.val_eq_imp
    simp [envelope_header.header_tag.HeaderTag.TYPE_MASK, UScalar.cast_val_eq, *] at *
    have hx : index.val < 65536 := by scalar_tac
    rw [Nat.add_mod]
    norm_num [Nat.mod_eq_of_lt hx]

/- Informal: `from_bits` inverts `bits` on each of the four wire types. -/
theorem wire_type_round_trip (w : WireType) :
    ∃ b, envelope_header.wire_type.WireType.bits w = ok b ∧
      envelope_header.wire_type.WireType.from_bits b = ok (some w) := by
  cases w <;> exact ⟨_, rfl, rfl⟩

/- Informal: `from_bits` is a total match. -/
theorem wire_type_from_bits_total (b : U64) :
    ∃ o, envelope_header.wire_type.WireType.from_bits b = ok o := by
  unfold envelope_header.wire_type.WireType.from_bits
  split <;> exact ⟨_, rfl⟩

/- Informal: the tag uses the low 32 bits of the varint. Its upper 29 bits give a nonzero
field number whenever decoding succeeds. -/
theorem proto_key_decode_spec (raw : U64) :
    envelope_header.proto_key.ProtoKey.decode raw ⦃ o =>
      ∀ k, o = some k → 0 < k.field.val ∧ k.field.val ≤ 536870911 ∧
        k.field.val = (raw.val % 2^32) / 8 ⦄ := by
  unfold envelope_header.proto_key.ProtoKey.decode
  simp only [lift, bind_ok]
  step as ⟨ field, hfield ⟩
  split
  · simp
  · rename_i hne
    step as ⟨ r, hr ⟩
    obtain ⟨ o, ho ⟩ := wire_type_from_bits_total r
    rw [ho]
    simp only [bind_ok]
    cases o with
    | none => simp
    | some w =>
      simp only [WP.spec_ok]
      intro k hk
      simp only [Option.some.injEq] at hk
      subst k
      simp [UScalar.cast_val_eq] at hfield
      have hbound := Nat.mod_lt raw.val (by decide : 0 < 2^32)
      refine ⟨?_, ?_, ?_⟩ <;> scalar_tac

/- Informal: induction on the bytes a varint may still take; each step reads one byte inside the
input, so a decoded varint ends past its start and within the input. -/
theorem varint_loop_progress (bytes : Slice U8) :
    ∀ (n : Nat) (value : U64) (shift : U32) (index width : Usize),
      10 - width.val = n → shift.val = 7 * width.val →
      envelope_header.varint.Varint.decode_loop bytes value shift index width ⦃ r =>
        ∀ x, r = some x → index.val < x.next.val ∧ x.next.val ≤ bytes.length ⦄ := by
  intro n
  induction n with
  | zero =>
    intro value shift index width hn hs
    rw [envelope_header.varint.Varint.decode_loop]
    have hnot : ¬ (width < envelope_header.varint.Varint.MAX_WIDTH) := by
      simp [envelope_header.varint.Varint.MAX_WIDTH]
      scalar_tac
    simp [hnot]
  | succ k ih =>
    intro value shift index width hn hs
    rw [envelope_header.varint.Varint.decode_loop]
    have hlt : width < envelope_header.varint.Varint.MAX_WIDTH := by
      simp [envelope_header.varint.Varint.MAX_WIDTH]
      scalar_tac
    have hw : width.val < 10 := by
      have h10 := hlt
      simp [envelope_header.varint.Varint.MAX_WIDTH] at h10
      scalar_tac
    have hsh : shift.val < 64 := by scalar_tac
    simp only [hlt, ↓reduceIte]
    split
    · simp
    · step as ⟨ byte, hbyte ⟩
      repeat step
      split
      · simp only [WP.spec_ok]
        intro x hx
        simp only [Option.some.injEq] at hx
        subst hx
        constructor <;> scalar_tac
      · refine WP.spec_mono (ih _ _ _ _ ?_ ?_) ?_
        · scalar_tac
        · scalar_tac
        · intro r hr x hx
          have := hr x hx
          constructor <;> scalar_tac

/- Informal: decoding starts the loop at `start` with no byte read. -/
theorem varint_decode_progress (bytes : Slice U8) (start : Usize) :
    envelope_header.varint.Varint.decode bytes start ⦃ r =>
      ∀ x, r = some x → start.val < x.next.val ∧ x.next.val ≤ bytes.length ⦄ := by
  unfold envelope_header.varint.Varint.decode
  exact varint_loop_progress bytes (10 - (0#usize).val) 0#u64 0#u32 start 0#usize rfl (by simp)

abbrev ProtoKey := envelope_header.proto_key.ProtoKey

/- Informal: a successful length-delimited field uses the low 32 bits and rejects lengths
whose sign bit is set. -/
theorem delimited_length_width (bytes : Slice U8) (key : ProtoKey) (raw : U64) (start : Usize)
    (hin : start.val ≤ bytes.length) :
    envelope_header.proto_field.ProtoField.delimited bytes key raw start ⦃ o =>
      ∀ f, o = some f → f.value.val = raw.val % 2^32 ∧ f.value.val ≤ 2147483647 ⦄ := by
  have hmod := Nat.mod_le (raw.val % 4294967296) (2 ^ System.Platform.numBits)
  have h32 := Nat.mod_lt raw.val (by decide : 0 < 4294967296)
  have h64 : raw.val % 4294967296 < 18446744073709551616 := Nat.lt_trans h32 (by decide)
  have hmax : (IScalar.hcast .U64 core.num.I32.MAX : U64).val = 2147483647 := by decide
  unfold envelope_header.proto_field.ProtoField.delimited
  step*

/- Informal: a value read after a key that lies within the input ends past the key and within
the input. -/
theorem scalar_progress (bytes : Slice U8) (key : ProtoKey) (after : Usize)
    (hin : after.val ≤ bytes.length) :
    envelope_header.proto_field.ProtoField.scalar bytes key after ⦃ r =>
      ∀ f, r = some f → after.val < f.value_end.val ∧ f.value_end.val ≤ bytes.length ⦄ := by
  unfold envelope_header.proto_field.ProtoField.scalar
  simp only [envelope_header.proto_key.ProtoKey.impl.wire_type, bind_ok]
  cases key.wire_type with
  | Varint =>
    simp only
    step with varint_decode_progress bytes after as ⟨ o, ho ⟩
    cases o with
    | none => simp
    | some v =>
      have hv := ho v rfl
      simp only [WP.spec_ok]
      intro f hf
      simp only [Option.some.injEq] at hf
      subst hf
      exact hv
  | Fixed64 =>
    unfold envelope_header.proto_field.ProtoField.fixed
    step*
  | LengthDelimited =>
    simp only
    step with varint_decode_progress bytes after as ⟨ o, ho ⟩
    cases o with
    | none => simp
    | some length =>
      have hl := ho length rfl
      have hmod := Nat.mod_le (length.value.val % 4294967296) (2 ^ System.Platform.numBits)
      simp only
      unfold envelope_header.proto_field.ProtoField.delimited
      step*
      simp [*]
      scalar_tac
  | StartGroup => simp
  | EndGroup => simp
  | Fixed32 =>
    unfold envelope_header.proto_field.ProtoField.fixed
    step*

/- Informal: a start-group key at the depth limit is refused, as protobuf-java's recursion limit. -/
theorem group_key_rejects_beyond_depth (bytes : Slice U8) (o : Array U32 100#usize) (inner : ProtoKey)
    (after : Usize) (h : inner.wire_type = .StartGroup) :
    envelope_header.proto_field.ProtoField.group_key bytes o
      envelope_header.proto_field.ProtoField.MAX_GROUP_DEPTH inner after = ok (none, o) := by
  simp [envelope_header.proto_field.ProtoField.group_key, envelope_header.proto_key.ProtoKey.impl.wire_type, h]

/- Informal: an end-group key closes only the group of its own field number. -/
theorem group_key_rejects_unmatched_end (bytes : Slice U8) (o : Array U32 100#usize) (depth : Usize)
    (inner : ProtoKey) (after : Usize) (h : inner.wire_type = .EndGroup) (hd : 0 < depth.val)
    (hlt : depth.val ≤ 100) (hm : o.val[depth.val - 1]! ≠ inner.field) :
    envelope_header.proto_field.ProtoField.group_key bytes o depth inner after ⦃ r => r.1 = none ⦄ := by
  have hlen : depth.val - 1 < o.val.length := by
    have hsize := o.property
    scalar_tac
  simp only [List.getElem!_eq_getElem?_getD, List.getElem?_eq_getElem hlen, Option.getD_some] at hm
  unfold envelope_header.proto_field.ProtoField.group_key
  simp only [envelope_header.proto_key.ProtoKey.impl.wire_type, envelope_header.proto_key.ProtoKey.impl.field, h,
    bind_ok]
  step*

/- Informal: each step inside an open group (depth 1 to the limit, as the loop calls it) moves
strictly forward and stays within the input. -/
theorem group_step_progress (bytes : Slice U8) (o : Array U32 100#usize) (depth position : Usize)
    (hd : 0 < depth.val) (hlt : depth.val ≤ 100) :
    envelope_header.proto_field.ProtoField.group_step bytes o depth position ⦃ r =>
      ∀ d p, r.1 = some (d, p) → position.val < p.val ∧ p.val ≤ bytes.length ∧ d.val ≤ 100 ⦄ := by
  unfold envelope_header.proto_field.ProtoField.group_step
  step with varint_decode_progress bytes position as ⟨ o', ho ⟩
  cases o' with
  | none => simp
  | some read =>
    have hr := ho read rfl
    simp only
    step with proto_key_decode_spec read.value as ⟨ k, hk ⟩
    cases k with
    | none => simp
    | some inner =>
      simp only
      unfold envelope_header.proto_field.ProtoField.group_key
      simp only [envelope_header.proto_key.ProtoKey.impl.wire_type, envelope_header.proto_key.ProtoKey.impl.field,
        bind_ok]
      have hin : read.next.val ≤ bytes.length := hr.2
      cases inner.wire_type
      all_goals first
        | (simp only
           step with scalar_progress bytes inner read.next hin as ⟨ f, hf ⟩
           cases f with
           | none => simp
           | some field =>
             have := hf field rfl
             simp only [WP.spec_ok]
             intro d p hp
             simp only [Option.some.injEq, Prod.mk.injEq] at hp
             obtain ⟨rfl, rfl⟩ := hp
             refine ⟨?_, ?_, ?_⟩ <;> scalar_tac)
        | (simp only [envelope_header.proto_field.ProtoField.MAX_GROUP_DEPTH]
           step*)

/- Informal: the remaining input length decreases on every successful step, even when a nested
group increases the depth. The cursor advances and stays within the input. -/
private theorem group_loop_end_in_input (bytes : Slice U8) :
    ∀ (remaining : Nat) (o : Array U32 100#usize) (depth position : Usize),
      bytes.length - position.val = remaining → position.val ≤ bytes.length → depth.val ≤ 100 →
      envelope_header.proto_field.ProtoField.group_loop (some (depth, position)) bytes o ⦃ r =>
        ∀ d p, r = some (d, p) → p.val ≤ bytes.length ⦄ := by
  intro remaining
  induction remaining using Nat.strong_induction_on with
  | ind remaining ih =>
    intro o depth position hremaining hpos hdepth
    by_cases hzero : depth = 0#usize
    · rw [envelope_header.proto_field.ProtoField.group_loop]
      simp [hzero, hpos]
    · rw [envelope_header.proto_field.ProtoField.group_loop]
      simp [hzero]
      have hpositive : 0 < depth.val := by scalar_tac
      step with group_step_progress bytes o depth position hpositive hdepth as ⟨ state, slots, hstate ⟩
      cases state with
      | none => rw [envelope_header.proto_field.ProtoField.group_loop]; simp
      | some pair =>
        rcases pair with ⟨ depth', position' ⟩
        obtain ⟨ hprogress, hpos', hdepth' ⟩ := hstate depth' position' rfl
        exact ih (bytes.length - position'.val) (by scalar_tac) slots depth' position' rfl hpos' hdepth'

/- Informal: the cursor after a skipped group still lies within the input. -/
theorem group_end_in_input (bytes : Slice U8) (key : ProtoKey) (start : Usize)
    (hstart : start.val ≤ bytes.length) :
    envelope_header.proto_field.ProtoField.group bytes key start ⦃ r =>
      ∀ field, r = some field → field.value_end.val ≤ bytes.length ⦄ := by
  unfold envelope_header.proto_field.ProtoField.group
  simp only [envelope_header.proto_key.ProtoKey.impl.field, bind_ok]
  step as ⟨ slots, hslots ⟩
  step with group_loop_end_in_input bytes (bytes.length - start.val) slots 1#usize start rfl hstart (by simp)
    as ⟨ result, hresult ⟩
  cases result with
  | none => simp
  | some pair =>
    rcases pair with ⟨ depth, position ⟩
    have hpos := hresult depth position rfl
    simp [hpos]

/- Informal: `from_byte` inverts `to_byte` on each of the ten manifests. -/
theorem control_manifest_round_trip (m : ControlManifest) :
    ∃ b, envelope_header.control_manifest.ControlManifest.to_byte m = ok b ∧
      envelope_header.control_manifest.ControlManifest.from_byte b = ok (some m) := by
  cases m <;> exact ⟨_, rfl, rfl⟩

/- Informal: the required key set contains exactly the bits at the wire keys of the `required` fields in
`ArteryControlFormats.proto:18-73`. A key is the field number times eight plus the wire type, which is 2 for
an embedded message or bytes and 0 for a varint. -/
theorem control_manifest_required_keys (m : ControlManifest) :
    envelope_header.control_manifest.ControlManifest.required_outer m ⦃ keys =>
      keys.bits.val = match m with
        | .Quarantined | .HandshakeReq => 2^10 + 2^18
        | .HandshakeRsp => 2^10
        | .ActorRefAdvertisement | .ManifestAdvertisement => 2^10 + 2^16 + 2^24
        | .ActorRefAdvertisementAck | .ManifestAdvertisementAck => 2^10 + 2^16
        | .SystemMessageEnvelope => 2^(1*8+2) + 2^(2*8) + 2^(4*8) + 2^(5*8+2)
        | .SystemMessageDeliveryAck | .SystemMessageDeliveryNack => 2^(1*8) + 2^(2*8+2) ⦄ := by
  cases m <;> unfold envelope_header.control_manifest.ControlManifest.required_outer <;>
    simp only [envelope_header.key_set.KeySet.from_bits, lift, bind_ok] <;> step*

/- Informal: the sending system is `ackReplyTo = 5` of a system message envelope, `from = 2` of its `Ack` and
`Nack`, and field 1 of every other message (`ArteryControlFormats.proto:18-73`). -/
theorem control_manifest_sender_field (m : ControlManifest) :
    envelope_header.control_manifest.ControlManifest.sender_field m ⦃ field =>
      field.val = match m with
        | .SystemMessageEnvelope => 5
        | .SystemMessageDeliveryAck | .SystemMessageDeliveryNack => 2
        | .Quarantined | .HandshakeReq | .HandshakeRsp | .ActorRefAdvertisement
        | .ActorRefAdvertisementAck | .ManifestAdvertisement | .ManifestAdvertisementAck => 1 ⦄ := by
  cases m <;> simp [envelope_header.control_manifest.ControlManifest.sender_field]

/- Informal: only `Quarantined` carries a nested `UniqueAddress` destination in field 2. -/
theorem control_manifest_unique_destination (m : ControlManifest) :
    envelope_header.control_manifest.ControlManifest.has_unique_destination m = ok true ↔
      m = .Quarantined := by
  cases m <;> simp [envelope_header.control_manifest.ControlManifest.has_unique_destination]

-- ============================================================================
-- 3. Handshake (`remote_handshake.qnt`)
-- ============================================================================

/- Informal: the timers are functions of the phase, as `timersMatchLanePhase` requires. -/
theorem timers_follow_phase (p : HandshakePhase) :
    (handshake.handshake_phase.HandshakePhase.retry_armed p = ok true ↔ p = .Waiting) ∧
      (handshake.handshake_phase.HandshakePhase.deadline_armed p = ok true ↔ (p = .Start ∨ p = .Waiting)) := by
  cases p <;>
    simp [handshake.handshake_phase.HandshakePhase.deadline_armed,
      handshake.handshake_phase.HandshakePhase.retry_armed]

/- Informal: only the first pull from `Start` moves the lane; a known peer completes it. -/
theorem first_pull_from_start_only (p : HandshakePhase) (known : Bool) :
    (p = .Start →
        handshake.handshake_phase.HandshakePhase.on_first_pull p known =
          ok (some (if known then .Completed else .Waiting))) ∧
      (p ≠ .Start → handshake.handshake_phase.HandshakePhase.on_first_pull p known = ok none) := by
  cases p <;> cases known <;> simp [handshake.handshake_phase.HandshakePhase.on_first_pull]

/- Informal: a waiting lane completes, and a completed lane arms neither timer. -/
theorem peer_known_completes_waiting_lane :
    handshake.handshake_phase.HandshakePhase.on_peer_known .Waiting = ok .Completed ∧
      handshake.handshake_phase.HandshakePhase.deadline_armed .Completed = ok false ∧
      handshake.handshake_phase.HandshakePhase.retry_armed .Completed = ok false := by
  simp [handshake.handshake_phase.HandshakePhase.on_peer_known,
    handshake.handshake_phase.HandshakePhase.deadline_armed,
    handshake.handshake_phase.HandshakePhase.retry_armed]

/- Informal: the deadline fires only in `Start` and `Waiting`, and `TimedOut` no longer runs. -/
theorem deadline_only_while_armed (p : HandshakePhase) :
    (handshake.handshake_phase.HandshakePhase.on_deadline p = ok (some .TimedOut) ↔
        (p = .Start ∨ p = .Waiting)) ∧
      handshake.handshake_phase.HandshakePhase.is_running .TimedOut = ok false := by
  cases p <;>
    simp [handshake.handshake_phase.HandshakePhase.on_deadline,
      handshake.handshake_phase.HandshakePhase.deadline_armed,
      handshake.handshake_phase.HandshakePhase.is_running]

/- Informal: an earlier deadline stays pending. A fresh deadline is remembered only when the
timer is armed and no first pull has been received. -/
theorem callback_deadline_order (p : HandshakePhase) (demand deferred : Bool) :
    handshake.handshake_phase.HandshakePhase.callback_deadline p demand deferred =
      ok (deferred || (!demand && (match p with | .Start | .Waiting => true | _ => false))) := by
  cases p <;> cases demand <;> cases deferred <;>
    simp [handshake.handshake_phase.HandshakePhase.callback_deadline,
      handshake.handshake_phase.HandshakePhase.deadline_armed]

/- Informal: a pending deadline wins at callback return; only a first pull in Start can resume. -/
theorem callback_return_priority (p : HandshakePhase) (demand deferred : Bool) :
    handshake.handshake_phase.HandshakePhase.callback_action p demand deferred = ok
      (match deferred, p, demand with
       | true, _, _ => .TimeOut
       | false, .Start, true => .FirstPull
       | _, _, _ => .Continue) := by
  cases p <;> cases demand <;> cases deferred <;>
    simp [handshake.handshake_phase.HandshakePhase.callback_action]

/- Informal: a completed lane can deliver only outside a callback with unconsumed demand.
A probe or injection that took the demand leaves the message pending. -/
theorem user_input_disposition (p : HandshakePhase) (callback demand probe inject : Bool) :
    handshake.handshake_phase.HandshakePhase.input_disposition p callback demand probe inject = ok
      (match p, callback, demand, probe, inject with
       | .Completed, false, true, _, false => some .Deliver
       | .Completed, false, true, _, true | .Completed, false, false, true, _ => some .Retain
       | _, _, _, _, _ => none) := by
  cases p <;> cases callback <;> cases demand <;> cases probe <;> cases inject <;>
    simp [handshake.handshake_phase.HandshakePhase.input_disposition,
      handshake.handshake_phase.HandshakePhase.passes_user_messages]

/- Informal: a running lane stops, an ended one stays ended. -/
theorem stopped_lane_ends (p : HandshakePhase) :
    handshake.handshake_phase.HandshakePhase.on_stop p = ok none ↔ (p = .TimedOut ∨ p = .Stopped) := by
  cases p <;>
    simp [handshake.handshake_phase.HandshakePhase.on_stop,
      handshake.handshake_phase.HandshakePhase.is_running]

/- Informal: the result is a conjunction of the guards of `receiveWith(_, _, true)`. -/
theorem completion_requires_peer_and_destination (kind : HandshakeKind) (control targets fromPeer : Bool)
    (h : handshake.handshake_acceptance.HandshakeAcceptance.completes kind control targets fromPeer = ok true) :
    fromPeer = true ∧ (kind = .Request → targets = true) ∧
      (kind = .Response → control = true) := by
  cases kind <;> cases control <;> cases targets <;> cases fromPeer <;>
    simp [handshake.handshake_acceptance.HandshakeAcceptance.completes] at h ⊢

/- Informal: only a control-stream response from the peer's address records use on receipt. -/
theorem response_records_use (kind : HandshakeKind) (control fromPeer : Bool) :
    handshake.handshake_acceptance.HandshakeAcceptance.records_use kind control fromPeer = ok true ↔
      kind = .Response ∧ control = true ∧ fromPeer = true := by
  cases kind <;> cases control <;> cases fromPeer <;>
    simp [handshake.handshake_acceptance.HandshakeAcceptance.records_use]

/- Informal: a completion renews the timestamp exactly when a different UID replaces a registered
one (`newQuarantined` keeps the old address). -/
theorem renews_only_on_replacement (registered : Option U64) (uid : U64) :
    handshake.handshake_acceptance.HandshakeAcceptance.renews registered uid = ok true ↔
      ∃ r, registered = some r ∧ r ≠ uid := by
  cases registered with
  | none => simp [handshake.handshake_acceptance.HandshakeAcceptance.renews]
  | some r =>
    by_cases h : r = uid <;> simp [handshake.handshake_acceptance.HandshakeAcceptance.renews, h]
    exact fun equal => h (UScalar.val_eq_imp r uid equal)

theorem liveness_probe_interval_max (quarantineIdle retry : U128) :
    handshake.liveness_probe_interval.LivenessProbeInterval.nanos quarantineIdle retry ⦃ interval =>
      interval.val = max (quarantineIdle.val / 10) retry.val ⦄ := by
  unfold handshake.liveness_probe_interval.LivenessProbeInterval.nanos
  step as ⟨ idleInterval, hIdle ⟩
  split <;> simp [*] <;> scalar_tac

theorem liveness_probe_only_on_control (stream : StreamId) :
    handshake.liveness_probe_interval.LivenessProbeInterval.is_enabled stream = ok true ↔ stream = .Control := by
  cases stream <;> simp [handshake.liveness_probe_interval.LivenessProbeInterval.is_enabled]

-- ============================================================================
-- 4. Compression tables (`remote_compression.qnt`)
-- ============================================================================

/- Informal: `127` wraps to `0` and every other version moves up by one. -/
theorem next_version_cyclic (v : TableVersion) (h : v.value.val ≤ 127) :
    compression_table.table_version.TableVersion.next v ⦃ n =>
      n.value.val ≤ 127 ∧ n.value.val = (v.value.val + 1) % 128 ⦄ := by
  unfold compression_table.table_version.TableVersion.next
  split
  · rename_i heq
    have h127 : v.value.val = 127 := by
      simp [heq, compression_table.table_version.TableVersion.MAX]
    simp [compression_table.table_version.TableVersion.FIRST, h127]
  · rename_i hne
    have h126 : v.value.val < 127 := by
      simp [compression_table.table_version.TableVersion.MAX] at hne
      scalar_tac
    step as ⟨ i, hi ⟩
    constructor
    · scalar_tac
    · rw [hi, Nat.mod_eq_of_lt (by scalar_tac)]

/- Informal: `promote` caps the count at `KEEP_OLD_TABLES`, the active version stays cyclic, and the
advertisement ends. -/
theorem promote_keeps_window (t : InboundTableVersions) (hc : t.old_count.val ≤ 3)
    (ha : t.active.value.val ≤ 127) :
    compression_table.inbound_table_versions.InboundTableVersions.promote t ⦃ p =>
      p.old_count.val ≤ 3 ∧ p.active.value.val ≤ 127 ∧ p.advertising = false ⦄ := by
  unfold compression_table.inbound_table_versions.InboundTableVersions.promote
  split
  · rename_i hlt
    step as ⟨ c, hcount ⟩
    step with next_version_cyclic t.active ha as ⟨ n, hn ⟩
    step*
    simp [compression_table.inbound_table_versions.InboundTableVersions.KEEP_OLD_TABLES] at hlt
    constructor <;> scalar_tac
  · step with next_version_cyclic t.active ha as ⟨ n, hn ⟩
    step*

/- Informal: without an advertisement in progress, an acknowledgement leaves the tables alone. -/
theorem confirm_without_advertisement_keeps_tables (t : InboundTableVersions) (v : TableVersion)
    (h : t.advertising = false) :
    compression_table.inbound_table_versions.InboundTableVersions.confirm t v = ok t := by
  simp [compression_table.inbound_table_versions.InboundTableVersions.confirm, h]

/- Informal: the acknowledged version is compared with the next one, `(active + 1) % 128`; any
other version leaves the tables alone. -/
theorem confirm_other_version_keeps_tables (t : InboundTableVersions) (v : TableVersion)
    (ha : t.active.value.val ≤ 127) (h : v.value.val ≠ (t.active.value.val + 1) % 128) :
    compression_table.inbound_table_versions.InboundTableVersions.confirm t v ⦃ r => r = t ⦄ := by
  unfold compression_table.inbound_table_versions.InboundTableVersions.confirm
  split
  · unfold compression_table.inbound_table_versions.InboundTableVersions.next_version
    step with next_version_cyclic t.active ha as ⟨ n, hn1, hn2 ⟩
    have hneq : ¬ (v.value = n.value) := by
      intro e
      apply h
      rw [← hn2, e]
    simp [compression_table.table_version.TableVersion.Insts.CoreCmpPartialEqTableVersion.eq, hneq]
  · simp

theorem confirm_next_version_promotes (t : InboundTableVersions) (v : TableVersion)
    (hAdvertising : t.advertising = true) (hActive : t.active.value.val ≤ 127)
    (hVersion : v.value.val = (t.active.value.val + 1) % 128) :
    compression_table.inbound_table_versions.InboundTableVersions.confirm t v ⦃ r =>
      r.active = v ∧ 0 < r.old_count.val ∧ r.old.val[0]? = some t.active ∧
      r.advertising = false ∧ r.resends.val = 0 ⦄ := by
  unfold compression_table.inbound_table_versions.InboundTableVersions.confirm
  simp only [hAdvertising, ite_true]
  unfold compression_table.inbound_table_versions.InboundTableVersions.next_version
  step with next_version_cyclic t.active hActive as ⟨ next, hNext, hValid ⟩
  have hEq : v.value = next.value := by scalar_tac
  simp [compression_table.table_version.TableVersion.Insts.CoreCmpPartialEqTableVersion.eq, hEq]
  unfold compression_table.inbound_table_versions.InboundTableVersions.promote
  split
  on_goal 1 => step as ⟨ c, hc ⟩
  all_goals
    step with next_version_cyclic t.active hActive as ⟨ active, _, hValue ⟩
    have hValueEq : active.value = v.value := UScalar.val_eq_imp _ _ (hValue.trans hVersion.symm)
    have hActiveEq : active = v := by cases active; cases v; congr 1
    subst active
    step*
  simp [compression_table.inbound_table_versions.InboundTableVersions.KEEP_OLD_TABLES, *]

/- Informal: induction on the old tables left; the loop returns `Old i` only for a retained entry
with the queried version. -/
theorem select_loop_matches (a : Array TableVersion 3#usize) (count : U8) (v : TableVersion)
    (hc : count.val ≤ 3) :
    ∀ (n : Nat) (index : U8), count.val - index.val = n →
      compression_table.inbound_table_versions.InboundTableVersions.select_loop a count v index ⦃ r =>
        r ≠ some .Active ∧ ∀ i, r = some (.Old i) → i.val < count.val ∧
          ∃ x : TableVersion, a.val[i.val]? = some x ∧ x.value = v.value ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [compression_table.inbound_table_versions.InboundTableVersions.select_loop]
    have hnot : ¬ (index < count) := by scalar_tac
    simp [hnot]
  | succ k ih =>
    intro index hn
    rw [compression_table.inbound_table_versions.InboundTableVersions.select_loop]
    have hlt : index < count := by scalar_tac
    simp only [hlt, ↓reduceIte, lift, bind_ok]
    have hb : (UScalar.cast .Usize index).val < 3 := by
      rw [U8.cast_Usize_val_eq]
      scalar_tac
    step as ⟨ x, hx ⟩
    simp only [compression_table.table_version.TableVersion.Insts.CoreCmpPartialEqTableVersion.eq, bind_ok]
    split
    · rename_i hMatch
      simp only [WP.spec_ok]
      refine ⟨by simp, ?_⟩
      intro i hi
      simp only [Option.some.injEq, compression_table.table_slot.TableSlot.Old.injEq] at hi
      subst hi
      refine ⟨by scalar_tac, x, ?_, of_decide_eq_true hMatch⟩
      rw [hx]
      simp [List.getElem?_eq_getElem (by scalar_tac : index.val < a.val.length)]
    · step as ⟨ index1, hindex1 ⟩
      exact ih index1 (by scalar_tac)

/- Informal: the active table matches by its version; otherwise the loop over the old tables does. -/
theorem select_matches_version (t : InboundTableVersions) (v : TableVersion) (hc : t.old_count.val ≤ 3) :
    compression_table.inbound_table_versions.InboundTableVersions.select t v ⦃ r =>
      (r = some .Active → t.active.value = v.value) ∧
      ∀ i, r = some (.Old i) → i.val < t.old_count.val ∧
        ∃ x : TableVersion, t.old.val[i.val]? = some x ∧ x.value = v.value ⦄ := by
  unfold compression_table.inbound_table_versions.InboundTableVersions.select
  simp only [compression_table.table_version.TableVersion.Insts.CoreCmpPartialEqTableVersion.eq, bind_ok]
  split
  · rename_i hMatch
    simp [of_decide_eq_true hMatch]
  · rename_i hne
    have := select_loop_matches t.old t.old_count v hc (t.old_count.val - (0#u8).val) 0#u8 rfl
    apply WP.spec_mono this
    intro r hr
    exact ⟨fun hact => absurd hact hr.1, hr.2⟩

/- Informal: `lookup` returns the index itself, and only when it is below the table size. -/
theorem lookup_within_table (index : U16) (len : Usize) :
    compression_table.compression_index.CompressionIndex.lookup index len ⦃ r =>
      ∀ p, r = some p → p.val = index.val ∧ p.val < len.val ⦄ := by
  unfold compression_table.compression_index.CompressionIndex.lookup
  step*

/- Informal: a remainder by a positive width is below the width. -/
theorem bucket_within_width (hash1 hash2 row : I32) (width : U32) (h : 0 < width.val) :
    compression_table.count_min_bucket.CountMinBucket.index hash1 hash2 row width ⦃ b =>
      b.val < width.val ⦄ := by
  unfold compression_table.count_min_bucket.CountMinBucket.index
  simp only [lift, bind_ok]
  step with UScalar.rem_spec as ⟨ r, hr ⟩
  scalar_tac

theorem bucket_at_1024_is_mathematical_remainder (hash1 hash2 row : I32) :
    compression_table.count_min_bucket.CountMinBucket.index hash1 hash2 row 1024#u32 ⦃ b =>
      b.val = ((hash1.val + row.val * hash2.val) % 1024).toNat ⦄ := by
  unfold compression_table.count_min_bucket.CountMinBucket.index
  simp only [lift, bind_ok]
  step with UScalar.rem_spec as ⟨ r, hr ⟩
  have hm : (0 : Int) ≤ Int.bmod (hash1.val + Int.bmod (row.val * hash2.val) (2^32)) (2^32) % ((2^32 : Nat) : Int) :=
    Int.emod_nonneg _ (by decide)
  have hdiv : (1024 : Int) ∣ ((2^32 : Nat) : Int) := ⟨4194304, by decide⟩
  have wrap (x : Int) : Int.bmod x (2^32) % 1024 = x % 1024 := calc
    _ = (Int.bmod x (2^32) % ((2^32 : Nat) : Int)) % 1024 := (Int.emod_emod_of_dvd _ hdiv).symm
    _ = (x % ((2^32 : Nat) : Int)) % 1024 := by rw [Int.bmod_emod]
    _ = _ := Int.emod_emod_of_dvd _ hdiv
  rw [hr]
  simp only [IScalar.hcast_val_eq, core.num.I32.wrapping_mul_val_eq, core.num.I32.wrapping_add_val_eq]
  change ((Int.bmod (hash1.val + Int.bmod (row.val * hash2.val) (2^32)) (2^32)) %
    ((2^32 : Nat) : Int)).toNat % (1024 : Int).toNat = _
  rw [← Int.toNat_emod (y := 1024) hm (by decide)]
  congr 1
  rw [Int.emod_emod_of_dvd _ hdiv, wrap, Int.add_emod, wrap, ← Int.add_emod]

-- ============================================================================
-- 5. System Message Delivery (`remote_system_message.qnt`, #441)
-- ============================================================================

private theorem u64_saturating_sub_val (x y : U64) :
    (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- Informal: `SeqNo::next` advances by exactly one when below `u64::MAX` (`remote_system_message.qnt`: `offerWith`). -/
theorem seq_no_next_strictly_monotonic (s : SeqNo) :
    system_message.seq_no.SeqNo.next s ⦃ r =>
      ∀ n, r = some n → n.raw.val = s.raw.val + 1 ∧ s.raw.val < n.raw.val ⦄ := by
  unfold system_message.seq_no.SeqNo.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec s.raw 1#u64
  cases h : U64.checked_add s.raw 1#u64 with
  | none => simp
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok]
    intro n hn
    cases hn
    exact ⟨by scalar_tac, by scalar_tac⟩

/- Informal: `SeqNo::next` returns `none` if and only if `s.raw = u64::MAX`. -/
theorem seq_no_next_none_at_max (s : SeqNo) :
    system_message.seq_no.SeqNo.next s ⦃ r => r = none ↔ s.raw.val = U64.max ⦄ := by
  unfold system_message.seq_no.SeqNo.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec s.raw 1#u64
  cases h : U64.checked_add s.raw 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, true_iff]
    scalar_tac
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok, reduceCtorEq, false_iff]
    scalar_tac

/- Informal: when the unacknowledged count reaches `capacity` (`system-message-buffer-size`),
`try_allocate` returns `none` so the caller quarantines the peer without advancing `highest`
(`remote_system_message.qnt`: `offerWith`, `withinCapacity`). -/
theorem try_allocate_rejects_full_window (w : DeliveryWindow)
    (hfull : w.highest.raw.val - w.acked.raw.val ≥ w.capacity.val) :
    system_message.delivery_window.DeliveryWindow.try_allocate w = ok none := by
  unfold system_message.delivery_window.DeliveryWindow.try_allocate
    system_message.delivery_window.DeliveryWindow.is_full
    system_message.delivery_window.DeliveryWindow.unacknowledged_count
    system_message.seq_no.SeqNo.distance_from
  simp only [bind_ok]
  have hdist := u64_saturating_sub_val w.highest.raw w.acked.raw
  have hge : core.num.U64.saturating_sub w.highest.raw w.acked.raw ≥ w.capacity := by
    scalar_tac
  simp [hge]

/- Informal: `try_allocate` preserves `acked ≤ highest` and `withinCapacity` (`highest - acked ≤ capacity`)
while returning a strictly greater `SeqNo` (`remote_system_message.qnt`: `offerWith`, `withinCapacity`). -/
theorem try_allocate_preserves_within_capacity (w : DeliveryWindow)
    (hord : w.acked.raw.val ≤ w.highest.raw.val) :
    system_message.delivery_window.DeliveryWindow.try_allocate w ⦃ r =>
      ∀ w' seq, r = some (w', seq) →
        seq = w'.highest ∧
        seq.raw.val = w.highest.raw.val + 1 ∧
        w'.acked = w.acked ∧
        w'.capacity = w.capacity ∧
        w'.acked.raw.val ≤ w'.highest.raw.val ∧
        w'.highest.raw.val - w'.acked.raw.val ≤ w'.capacity.val ⦄ := by
  unfold system_message.delivery_window.DeliveryWindow.try_allocate
    system_message.delivery_window.DeliveryWindow.is_full
    system_message.delivery_window.DeliveryWindow.unacknowledged_count
    system_message.seq_no.SeqNo.distance_from
  simp only [bind_ok]
  have hdist := u64_saturating_sub_val w.highest.raw w.acked.raw
  split
  · simp
  · rename_i hnotfull
    have hlt : w.highest.raw.val - w.acked.raw.val < w.capacity.val := by scalar_tac
    step with seq_no_next_strictly_monotonic w.highest as ⟨ o, ho ⟩
    cases o with
    | none => simp
    | some next =>
      have hnext := ho next rfl
      simp only [WP.spec_ok]
      intro w' seq hpair
      cases hpair
      refine ⟨rfl, hnext.1, rfl, rfl, by scalar_tac, by scalar_tac⟩

/- Informal: `apply_reply` implements `prefix(acked, highest, seq)` from `remote_system_message.qnt`
(`replyReleasesOnlyPrefix`), advancing `acked` iff `acked < seq ≤ highest` and leaving stale or
future replies as no-ops. -/
theorem apply_reply_releases_only_prefix (w : DeliveryWindow) (seq : SeqNo) :
    system_message.delivery_window.DeliveryWindow.apply_reply w seq ⦃ r =>
      r.1.highest = w.highest ∧
      r.1.capacity = w.capacity ∧
      (if w.acked.raw.val < seq.raw.val ∧ seq.raw.val ≤ w.highest.raw.val
        then r.1.acked = seq ∧ r.2 = true
        else r.1 = w ∧ r.2 = false) ⦄ := by
  unfold system_message.delivery_window.DeliveryWindow.apply_reply
    system_message.seq_no.SeqNo.is_at_most
    system_message.seq_no.SeqNo.is_after
  simp only [bind_ok]
  split
  · rename_i hle
    split
    · rename_i hgt
      have hcond : w.acked.raw.val < seq.raw.val ∧ seq.raw.val ≤ w.highest.raw.val := by
        constructor <;> scalar_tac
      simp [hcond]
    · rename_i hng
      have hcond : ¬ (w.acked.raw.val < seq.raw.val ∧ seq.raw.val ≤ w.highest.raw.val) := by
        scalar_tac
      simp [hcond]
  · rename_i hnle
    have hcond : ¬ (w.acked.raw.val < seq.raw.val ∧ seq.raw.val ≤ w.highest.raw.val) := by
      scalar_tac
    simp [hcond]

/- Informal: `apply_reply` preserves `acked ≤ highest` and `withinCapacity`. -/
theorem apply_reply_preserves_within_capacity (w : DeliveryWindow) (seq : SeqNo)
    (hord : w.acked.raw.val ≤ w.highest.raw.val)
    (hcap : w.highest.raw.val - w.acked.raw.val ≤ w.capacity.val) :
    system_message.delivery_window.DeliveryWindow.apply_reply w seq ⦃ r =>
      r.1.acked.raw.val ≤ r.1.highest.raw.val ∧
      r.1.highest.raw.val - r.1.acked.raw.val ≤ r.1.capacity.val ⦄ := by
  step with apply_reply_releases_only_prefix w seq as ⟨ res, hhi, hcapEq, hbranch ⟩
  split at hbranch
  · rename_i hcond
    rcases hbranch with ⟨ hack, _ ⟩
    rw [hhi, hcapEq, hack]
    constructor <;> scalar_tac
  · rcases hbranch with ⟨ heq, _ ⟩
    rw [heq]
    exact ⟨hord, hcap⟩

/- Informal: `ReceiptDecision::evaluate` matches all four clauses of `receiptIsInOrder` in
`remote_system_message.qnt` (`receiveWith`): in-order delivers and emits `Ack(incoming)`,
gaps suppress delivery and emit `Nack(last_received)`, and duplicates suppress delivery and
emit `Ack(last_received)`. -/
theorem receipt_decision_in_order_and_duplicate_suppression (last_received incoming : SeqNo)
    (hmax : last_received.raw.val < U64.max) :
    system_message.receipt_decision.ReceiptDecision.evaluate last_received incoming ⦃ r =>
      ∃ d, r = some d ∧
        d.delivered = decide (incoming.raw.val = last_received.raw.val + 1) ∧
        d.reply_kind = (if incoming.raw.val > last_received.raw.val + 1 then .Nack else .Ack) ∧
        d.reply_seq = (if d.delivered then incoming else last_received) ∧
        d.next_last_received = (if d.delivered then incoming else last_received) ⦄ := by
  unfold system_message.receipt_decision.ReceiptDecision.evaluate
    system_message.seq_no.SeqNo.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec last_received.raw 1#u64
  cases h : U64.checked_add last_received.raw 1#u64 with
  | none =>
    rw [h] at hspec
    exfalso
    scalar_tac
  | some expected_raw =>
    rw [h] at hspec
    have hexp : expected_raw.val = last_received.raw.val + 1 := by scalar_tac
    unfold system_message.seq_no.SeqNo.impl.raw
    simp only [bind_ok]
    split
    · rename_i heq
      have hval : incoming.raw.val = last_received.raw.val + 1 := by scalar_tac
      have hnotgt : ¬ (incoming.raw.val > last_received.raw.val + 1) := by scalar_tac
      simp only [WP.spec_ok]
      refine ⟨_, rfl, by simp [hval], by simp [hnotgt], rfl, rfl⟩
    · rename_i hneq
      split
      · rename_i hgt
        have hval_ne : ¬ (incoming.raw.val = last_received.raw.val + 1) := by scalar_tac
        have hval_gt : incoming.raw.val > last_received.raw.val + 1 := by scalar_tac
        simp only [WP.spec_ok]
        refine ⟨_, rfl, by simp [hval_ne], by simp [hval_gt], rfl, rfl⟩
      · rename_i hngt
        have hval_ne : ¬ (incoming.raw.val = last_received.raw.val + 1) := by scalar_tac
        have hval_ngt : ¬ (incoming.raw.val > last_received.raw.val + 1) := by scalar_tac
        simp only [WP.spec_ok]
        refine ⟨_, rfl, by simp [hval_ne], by simp [hval_ngt], rfl, rfl⟩

/- Informal: duplicate system messages (`incoming ≤ last_received`) are never delivered and emit
cumulative `Ack(last_received)` (`remote_system_message.qnt`: `receiveWith`, `receiptIsInOrder`). -/
theorem receipt_decision_suppresses_duplicates (last_received incoming : SeqNo)
    (hmax : last_received.raw.val < U64.max)
    (hdup : incoming.raw.val ≤ last_received.raw.val) :
    system_message.receipt_decision.ReceiptDecision.evaluate last_received incoming ⦃ r =>
      ∃ d, r = some d ∧ d.delivered = false ∧ d.reply_kind = .Ack ∧
        d.reply_seq = last_received ∧ d.next_last_received = last_received ⦄ := by
  step with receipt_decision_in_order_and_duplicate_suppression last_received incoming hmax as ⟨ r, d, hr, hdel, hkind, hseq, hnext ⟩
  have hne : ¬ (incoming.raw.val = last_received.raw.val + 1) := by scalar_tac
  have hngt : ¬ (incoming.raw.val > last_received.raw.val + 1) := by scalar_tac
  simp only [hne, decide_false] at hdel
  simp only [hngt, ↓reduceIte] at hkind
  simp only [hdel, Bool.false_eq_true, ↓reduceIte] at hseq hnext
  exact ⟨d, hr, hdel, hkind, hseq, hnext⟩

/- Informal: `clear` resets `acked` and `highest` to `SeqNo::ZERO` while returning the exact
count of discarded unacknowledged messages (`remote_system_message.qnt`: `clearQueues`). -/
theorem clear_resets_window_and_counts_discarded (w : DeliveryWindow) :
    system_message.delivery_window.DeliveryWindow.clear w ⦃ r =>
      r.1.acked = system_message.seq_no.SeqNo.ZERO ∧
      r.1.highest = system_message.seq_no.SeqNo.ZERO ∧
      r.1.capacity = w.capacity ∧
      r.2.val = w.highest.raw.val - w.acked.raw.val ⦄ := by
  unfold system_message.delivery_window.DeliveryWindow.clear
    system_message.delivery_window.DeliveryWindow.unacknowledged_count
    system_message.delivery_window.DeliveryWindow.new
    system_message.seq_no.SeqNo.distance_from
  simp only [bind_ok, WP.spec_ok, true_and]
  exact u64_saturating_sub_val w.highest.raw w.acked.raw

/- Informal: incarnation clear and reply UID admission match `remote_system_message.qnt`
(`clearDelivery`, `admittedFromPeer`). -/
theorem clear_incarnation_and_uid_guards (obs ann : U32) (peer rep : U64) :
    system_message.delivery_window.DeliveryWindow.should_clear_for_incarnation obs ann =
      ok (decide (ann.val ≤ obs.val)) ∧
    system_message.delivery_window.DeliveryWindow.is_reply_uid_valid peer rep =
      ok (decide (rep = peer)) := by
  unfold system_message.delivery_window.DeliveryWindow.should_clear_for_incarnation
    system_message.delivery_window.DeliveryWindow.is_reply_uid_valid
  exact ⟨by congr 1, rfl⟩

/- Informal: `DeliveryPhase` draining and terminal-stop transitions match `remote_system_message.qnt`
(`upstreamFinished`, `completeReplyWith`, `stoppedStageDoesNotReopenTest`). -/
theorem delivery_phase_draining_and_stopped (p : DeliveryPhase) (has_pending advanced all_acked : Bool) :
    (system_message.delivery_phase.DeliveryPhase.on_upstream_finished .Open false = ok (some .Stopped)) ∧
    (system_message.delivery_phase.DeliveryPhase.on_upstream_finished .Open true = ok (some .Draining)) ∧
    (system_message.delivery_phase.DeliveryPhase.on_upstream_finished .Stopped has_pending = ok none) ∧
    (system_message.delivery_phase.DeliveryPhase.on_reply_drained .Draining advanced all_acked =
      ok (if advanced && all_acked then .Stopped else .Draining)) ∧
    (system_message.delivery_phase.DeliveryPhase.on_reply_drained .Stopped advanced all_acked = ok .Stopped) ∧
    (p = .Stopped → system_message.delivery_phase.DeliveryPhase.is_running p = ok false) := by
  refine ⟨rfl, rfl, rfl, ?_, ?_, ?_⟩
  · cases advanced <;> cases all_acked <;>
      simp [system_message.delivery_phase.DeliveryPhase.on_reply_drained]
  · simp [system_message.delivery_phase.DeliveryPhase.on_reply_drained]
  · intro hp
    subst hp
    rfl

/- Informal: a removed association is detached from the registry, so it parks no inbound
envelope whether or not its slot is free. -/
theorem removed_parks_no_inbound (slotOccupied : Bool) :
    quarantine.quarantine_stream_state.QuarantineStreamState.admits_inbound .Removed slotOccupied = ok false := by
  simp [quarantine.quarantine_stream_state.QuarantineStreamState.admits_inbound]

/- Informal: an association that is not removed parks an inbound envelope exactly when no frame
is already parked. -/
theorem live_parks_inbound_only_into_empty_slot (state : QuarantineStreamState) (slotOccupied : Bool)
    (live : state ≠ .Removed) :
    quarantine.quarantine_stream_state.QuarantineStreamState.admits_inbound state slotOccupied =
      ok (!slotOccupied) := by
  cases state with
  | Removed => exact absurd rfl live
  | Active | Idle => simp [quarantine.quarantine_stream_state.QuarantineStreamState.admits_inbound]

/- Informal: an inbound `Quarantined` notice publishes `ThisActorSystemQuarantinedEvent` if and only
if both the target address and target incarnation UID match the local system
(`ArteryTransport.scala:591-599`, `remote_quarantine.qnt`: `inboundQuarantinedTargetMatches`). -/
theorem quarantined_notice_publishes_iff_exact_target
    (address_matches : Bool) (local_uid target_uid : U64) :
    quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.evaluate
      address_matches local_uid target_uid = ok .Publish ↔
      address_matches = true ∧ target_uid = local_uid := by
  cases address_matches
  · simp [quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.evaluate]
  · by_cases h : target_uid = local_uid <;>
      simp [quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.evaluate, h]

/- Informal: any address mismatch or stale UID evaluates to `Ignore` and never publishes. -/
theorem quarantined_notice_ignores_mismatch
    (address_matches : Bool) (local_uid target_uid : U64)
    (hmismatch : address_matches = false ∨ target_uid ≠ local_uid) :
    quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.evaluate
      address_matches local_uid target_uid = ok .Ignore := by
  rcases hmismatch with haddr | huid
  · simp [haddr, quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.evaluate]
  · cases address_matches <;>
      simp [huid, quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.evaluate]

/- Informal: `should_publish` is `true` if and only if the decision is `Publish`. -/
theorem quarantined_notice_should_publish_spec (d : QuarantinedNoticeDecision) :
    quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.should_publish d = ok true ↔
      d = .Publish := by
  cases d <;>
    simp [quarantine.quarantined_notice_decision.QuarantinedNoticeDecision.should_publish]

-- ============================================================================
-- 6. Restart Counter (`remote_restart_counter_contract.qnt`, #550, #3019)
-- ============================================================================

private theorem u32_saturating_add_one_val (x : U32) (h : x.val < U32.max) :
    (core.num.U32.saturating_add x 1#u32).val = x.val + 1 := by
  have hm : UScalar.max UScalarTy.U32 = 2 ^ 32 - 1 := by simp [U32.max_eq]
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm]
  have h1 : (1#u32).val = 1 := by scalar_tac
  simp only [UScalar.val] at h1
  rw [h1, Nat.min_eq_right (by scalar_tac)]
  simp only [UScalarTy.numBits]
  exact Nat.mod_eq_of_lt (by scalar_tac)

private theorem u32_saturating_add_one_pos (x : U32) :
    1 ≤ (core.num.U32.saturating_add x 1#u32).val := by
  have hm : UScalar.max UScalarTy.U32 = 2 ^ 32 - 1 := by simp [U32.max_eq]
  have h1 : (1#u32).val = 1 := by scalar_tac
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm]
  simp only [UScalar.val] at h1
  rw [h1]
  simp only [UScalarTy.numBits]
  have hmod : (Min.min (2 ^ 32 - 1) (x.bv.toNat + 1)) % 2 ^ 32 =
      Min.min (2 ^ 32 - 1) (x.bv.toNat + 1) :=
    Nat.mod_eq_of_lt (by scalar_tac)
  rw [hmod]
  scalar_tac

/- Informal: one more restart of an `Int` count. The sum wraps from `Int.MaxValue` to `Int.MinValue`
and is exact otherwise. -/
private theorem i32_wrapping_add_one_val (x : I32) :
    (core.num.I32.wrapping_add x 1#i32).val =
      if x.val = I32.max then I32.min else x.val + 1 := by
  rw [core.num.I32.wrapping_add_val_eq]
  have h1 : (1#i32).val = 1 := by scalar_tac
  have hlo : (-2147483648 : Int) ≤ x.val := by scalar_tac
  have hhi : x.val ≤ (2147483647 : Int) := by scalar_tac
  rw [h1]
  split
  · rename_i h
    have hx : x.val = 2147483647 := by simpa [I32.max_eq] using h
    rw [hx]
    simp [I32.min_eq]
  · rename_i h
    have hne : x.val ≠ 2147483647 := by simpa [I32.max_eq] using h
    exact Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)

private theorem u64_saturating_add_ge_right (x y : U64) :
    y.val ≤ (core.num.U64.saturating_add x y).val := by
  have hy : y.val ≤ UScalar.max UScalarTy.U64 := by scalar_tac
  have hm : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  simp only [core.num.U64.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm] at hy ⊢
  simp only [UScalarTy.numBits]
  have hmod : (Min.min (2 ^ 64 - 1) (x.bv.toNat + y.bv.toNat)) % 2 ^ 64 =
      Min.min (2 ^ 64 - 1) (x.bv.toNat + y.bv.toNat) :=
    Nat.mod_eq_of_lt (by scalar_tac)
  rw [hmod]
  simp only [UScalar.val] at hy
  scalar_tac

private theorem u64_saturating_add_le_sum (x y : U64) :
    (core.num.U64.saturating_add x y).val ≤ x.val + y.val := by
  have hm : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  simp only [core.num.U64.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm]
  simp only [UScalarTy.numBits]
  have hmod : (Min.min (2 ^ 64 - 1) (x.bv.toNat + y.bv.toNat)) % 2 ^ 64 =
      Min.min (2 ^ 64 - 1) (x.bv.toNat + y.bv.toNat) :=
    Nat.mod_eq_of_lt (by scalar_tac)
  rw [hmod]
  scalar_tac

/- Informal: `RestartWindow::new` initializes count to 0 and deadline to `now + timeout`
(saturating), preserving `deadline ≥ timeout` (`RestartCounter.scala:35`;
`remote_restart_counter_contract.qnt`: `initWith`). -/
theorem restart_window_new_spec (max_restarts : I32) (timeout_nanos now_nanos : U64) :
    restart_window.RestartWindow.new max_restarts timeout_nanos now_nanos ⦃ w =>
      w.max_restarts = max_restarts ∧
      w.timeout_nanos = timeout_nanos ∧
      w.count = 0#i32 ∧
      w.deadline_nanos = core.num.U64.saturating_add now_nanos timeout_nanos ∧
      timeout_nanos.val ≤ w.deadline_nanos.val ⦄ := by
  unfold restart_window.RestartWindow.new
  simp only [lift, bind_ok, WP.spec_ok, true_and]
  exact u64_saturating_add_ge_right now_nanos timeout_nanos

/- Informal: while `now ≤ deadline` (`deadline.hasTimeLeft()`), `record_restart` keeps `deadline` and
adds one to the `Int` count, which wraps after `Int.MaxValue` (`RestartCounter.scala:26,52-53`). It
allows the restart iff `count' ≤ max_restarts` (`:58`). Count and limit are any `Int`
(`remote_restart_counter_contract.qnt`: `restart`, `plusOne`, `allowedMatchesLimit`). -/
theorem restart_window_within_deadline_increments (w : RestartWindow) (now_nanos : U64)
    (hleft : now_nanos.val ≤ w.deadline_nanos.val) :
    restart_window.RestartWindow.record_restart w now_nanos ⦃ r =>
      r.1.max_restarts = w.max_restarts ∧
      r.1.timeout_nanos = w.timeout_nanos ∧
      r.1.count.val = (if w.count.val = I32.max then I32.min else w.count.val + 1) ∧
      r.1.deadline_nanos = w.deadline_nanos ∧
      r.2 = decide (r.1.count.val ≤ w.max_restarts.val) ⦄ := by
  unfold restart_window.RestartWindow.record_restart
  have hle : now_nanos ≤ w.deadline_nanos := by scalar_tac
  simp only [hle, ↓reduceIte, lift, bind_ok]
  refine (WP.spec_ok _).2 ⟨rfl, rfl, i32_wrapping_add_one_val w.count, rfl, ?_⟩
  congr 1

/- Informal: once `deadline < now` (the timeout window is over), `record_restart` resets
`count` to `1`, sets `deadline` to `now + timeout` (saturating), preserves
`timeout ≤ deadline ≤ now + timeout`, and allows iff `1 ≤ max_restarts`
(`RestartCounter.scala:55,58`; `remote_restart_counter_contract.qnt`: `restart`,
`restartAfterTheWindowCountsOne`, `allowedMatchesLimit`). -/
theorem restart_window_expired_resets_to_one (w : RestartWindow) (now_nanos : U64)
    (hexp : w.deadline_nanos.val < now_nanos.val) :
    restart_window.RestartWindow.record_restart w now_nanos ⦃ r =>
      r.1.max_restarts = w.max_restarts ∧
      r.1.timeout_nanos = w.timeout_nanos ∧
      r.1.count = 1#i32 ∧
      r.1.deadline_nanos = core.num.U64.saturating_add now_nanos w.timeout_nanos ∧
      w.timeout_nanos.val ≤ r.1.deadline_nanos.val ∧
      r.1.deadline_nanos.val ≤ now_nanos.val + w.timeout_nanos.val ∧
      r.2 = decide (1 ≤ w.max_restarts.val) ⦄ := by
  unfold restart_window.RestartWindow.record_restart
  have hnot : ¬ (now_nanos ≤ w.deadline_nanos) := by scalar_tac
  simp only [hnot, ↓reduceIte, lift, bind_ok]
  refine (WP.spec_ok _).2 ⟨rfl, rfl, rfl, rfl,
    u64_saturating_add_ge_right now_nanos w.timeout_nanos,
    u64_saturating_add_le_sum now_nanos w.timeout_nanos, ?_⟩
  exact decide_eq_decide.mpr ⟨fun _ => by scalar_tac, fun _ => by scalar_tac⟩

/- Informal: on every transition, for every `Int` as the count and as the limit, `record_restart`
allows the restart iff `count' ≤ max_restarts` (`RestartCounter.scala:58`;
`remote_restart_counter_contract.qnt`: `allowedMatchesLimit`). -/
theorem restart_window_allowed_matches_limit (w : RestartWindow) (now_nanos : U64) :
    restart_window.RestartWindow.record_restart w now_nanos ⦃ r =>
      r.2 = decide (r.1.count.val ≤ w.max_restarts.val) ⦄ := by
  by_cases h : now_nanos.val ≤ w.deadline_nanos.val
  · step with restart_window_within_deadline_increments w now_nanos h
    assumption
  · have hexp : w.deadline_nanos.val < now_nanos.val := by scalar_tac
    step with restart_window_expired_resets_to_one w now_nanos hexp
    have h1 : (1#i32).val = 1 := by scalar_tac
    simp [*]

/- Informal: the restart after `Int.MaxValue` restarts in one window has the count `Int.MinValue`, which
no limit is below, so it is allowed whatever the limit is (`RestartCounter.scala:53,58`;
`remote_restart_counter_contract.qnt`: `restartAfterIntMaxIsAllowedAgainTest`). -/
theorem restart_window_wraps_and_allows_after_int_max (w : RestartWindow) (now_nanos : U64)
    (hleft : now_nanos.val ≤ w.deadline_nanos.val) (hmax : w.count.val = I32.max) :
    restart_window.RestartWindow.record_restart w now_nanos ⦃ r =>
      r.1.count.val = I32.min ∧ r.2 = true ⦄ := by
  step with restart_window_within_deadline_increments w now_nanos hleft
  have hcount : r.1.count.val = I32.min := by simp_all
  refine ⟨hcount, ?_⟩
  have hle : r.1.count.val ≤ w.max_restarts.val := by scalar_tac
  simp_all

open association_state.association_incarnation
open association_state.incarnation_transition
open association_state.remote_uid_state
open association_state.uid_quarantine_status
open association_state.uid_registration_decision
open association_state.inbound_delivery_decision

/- Informal: `AssociationIncarnation::new` starts at incarnation 1 with `peer_uid = none`,
and completing a handshake when `peer_uid = none` sets `peer_uid = some uid` without
incrementing `incarnation` (`remote_association.qnt`: `init`, `completeHandshake`). -/
theorem association_incarnation_initial_registration (s : AssociationIncarnation) (uid : U64)
    (hnone : s.peer_uid = none) :
    association_state.association_incarnation.AssociationIncarnation.new ⦃ init =>
      init.incarnation = 1#u32 ∧ init.peer_uid = none ⦄ ∧
    association_state.association_incarnation.AssociationIncarnation.complete_handshake s uid ⦃ r =>
      r.1.incarnation = s.incarnation ∧
      r.1.peer_uid = some uid ∧
      r.2 = IncarnationTransition.InitialRegistration ⦄ := by
  constructor
  · unfold association_state.association_incarnation.AssociationIncarnation.new
    unfold association_state.association_incarnation.AssociationIncarnation.INITIAL_INCARNATION
    simp only [WP.spec_ok, and_self]
  · unfold association_state.association_incarnation.AssociationIncarnation.complete_handshake
    simp only [hnone, WP.spec_ok, and_self]

/- Informal: repeating `complete_handshake` with the already-registered UID is idempotent:
`incarnation` and `peer_uid` stay unchanged and `IncarnationTransition.Unchanged` is returned
(`remote_association.qnt`: `completeHandshake`, `sameUidNoIncrement`). -/
theorem association_incarnation_same_uid_idempotent (s : AssociationIncarnation) (uid : U64)
    (hsome : s.peer_uid = some uid) :
    association_state.association_incarnation.AssociationIncarnation.complete_handshake s uid ⦃ r =>
      r.1 = s ∧ r.2 = IncarnationTransition.Unchanged ⦄ := by
  unfold association_state.association_incarnation.AssociationIncarnation.complete_handshake
  simp only [hsome, ↓reduceIte, WP.spec_ok, and_self]

/- Informal: completing a handshake with a different UID (including a delayed old-UID
`HandshakeRsp` after a newer incarnation) saturating-increments `incarnation`, replaces
`peer_uid`, and returns `NewIncarnation cur` whose `renews_last_used` is `true`
(`remote_association.qnt`: `completeHandshake`, `incarnationPositive`, `incarnationMonotonic`). -/
theorem association_incarnation_replacement_and_delayed_old_uid
    (s : AssociationIncarnation) (cur uid : U64)
    (hsome : s.peer_uid = some cur) (hne : cur ≠ uid) :
    association_state.association_incarnation.AssociationIncarnation.complete_handshake s uid ⦃ r =>
      r.1.incarnation = core.num.U32.saturating_add s.incarnation 1#u32 ∧
      1 ≤ r.1.incarnation.val ∧
      (s.incarnation.val < U32.max → r.1.incarnation.val = s.incarnation.val + 1) ∧
      r.1.peer_uid = some uid ∧
      r.2 = IncarnationTransition.NewIncarnation cur ⦄ := by
  unfold association_state.association_incarnation.AssociationIncarnation.complete_handshake
  simp only [hsome, hne, ↓reduceIte, lift, bind_ok]
  refine (WP.spec_ok _).2 ⟨rfl, u32_saturating_add_one_pos s.incarnation,
    u32_saturating_add_one_val s.incarnation, rfl, rfl⟩

/- Informal: `uid_state` maps `peer_uid = none` to `UidUnknown`, `some _` + `NotQuarantined`
to `UidKnown`, and `some _` + either quarantine status to `UidQuarantined`
(`ArteryTransport.scala:150-156`). -/
theorem association_uid_state_classification
    (s : AssociationIncarnation) (q : UidQuarantineStatus) :
    association_state.association_incarnation.AssociationIncarnation.uid_state s q ⦃ st =>
      (s.peer_uid = none → st = RemoteUidState.UidUnknown) ∧
      (s.peer_uid.isSome → q = UidQuarantineStatus.NotQuarantined → st = RemoteUidState.UidKnown) ∧
      (s.peer_uid.isSome → q ≠ UidQuarantineStatus.NotQuarantined →
        st = RemoteUidState.UidQuarantined) ⦄ := by
  unfold association_state.association_incarnation.AssociationIncarnation.uid_state
  cases h : s.peer_uid <;> cases q <;> simp [WP.spec_ok]

/- Informal: `UidRegistrationDecision.evaluate` rejects self-address, admits an unowned UID for
any distinct remote address (including a peer presenting the local numeric UID), is idempotent
for same-peer re-registration, and rejects cross-association collisions while preserving the
existing owner (`Association.scala:1184-1204`, `ArteryTransport.scala:775-799`). -/
theorem uid_registration_decision_spec
    (same_as_local : Bool) (target : U32) (existing : Option U32) :
    association_state.uid_registration_decision.UidRegistrationDecision.evaluate
      same_as_local target existing ⦃ d =>
      (same_as_local = true → d = UidRegistrationDecision.RejectedSelfAddress) ∧
      (same_as_local = false → existing = none → d = UidRegistrationDecision.Registered) ∧
      (same_as_local = false → existing = some target → d = UidRegistrationDecision.AlreadyOwned) ∧
      (∀ owner, same_as_local = false → existing = some owner → owner ≠ target →
        d = UidRegistrationDecision.Collision owner) ⦄ := by
  unfold association_state.uid_registration_decision.UidRegistrationDecision.evaluate
  cases same_as_local
  · cases existing with
    | none => simp [WP.spec_ok]
    | some owner =>
      by_cases heq : owner = target
      · subst heq; simp [WP.spec_ok]
      · simp [heq, WP.spec_ok]
  · simp [WP.spec_ok]

/- Informal: a message is delivered iff `associationsByUid` holds an association for its origin UID
(`Codecs.scala:428`, `Handshake.scala:330-335`) and that association does not have the UID quarantined
(`InboundQuarantineCheck.scala:43-76`). `status` is the quarantine status there, `none` without such an
association. Neither the connection nor the current UID of the peer is an input
(`Association.scala:1178-1205`; `remote_association_contract.qnt`: `deliversExactlyKnownUids`,
`uidStaysWithItsOwner`). -/
theorem inbound_delivery_iff_registered_and_not_quarantined (status : Option UidQuarantineStatus) :
    association_state.inbound_delivery_decision.InboundDeliveryDecision.evaluate status ⦃ d =>
      (d = InboundDeliveryDecision.Deliver) ↔ status = some UidQuarantineStatus.NotQuarantined ⦄ := by
  unfold association_state.inbound_delivery_decision.InboundDeliveryDecision.evaluate
  cases status with
  | none => simp [WP.spec_ok]
  | some q => cases q <;> simp [WP.spec_ok]

/- Informal: a UID without a registered association is unknown, and only such a UID is: `InboundHandshake`
drops the message before `InboundQuarantineCheck` sees it (`Handshake.scala:318-335`,
`ArteryTransport.scala:961-969`). It holds for a UID that `removeUnusedQuarantinedByUid` removed
(`Association.scala:1240-1264`; `remote_association_contract.qnt`: `unregisteredUidIsUnknown`). -/
theorem inbound_delivery_unknown_iff_unregistered (status : Option UidQuarantineStatus) :
    association_state.inbound_delivery_decision.InboundDeliveryDecision.evaluate status ⦃ d =>
      (d = InboundDeliveryDecision.DropUnknownOrigin) ↔ status = none ⦄ := by
  unfold association_state.inbound_delivery_decision.InboundDeliveryDecision.evaluate
  cases status with
  | none => simp [WP.spec_ok]
  | some q => cases q <;> simp [WP.spec_ok]

/- Informal: a registered UID that is quarantined is dropped as quarantined, and as harmless exactly when the
quarantine is (`InboundQuarantineCheck.scala:43-76`; `remote_association_contract.qnt`:
`deliversExactlyKnownUids`). -/
theorem inbound_delivery_quarantined_iff (status : Option UidQuarantineStatus) :
    association_state.inbound_delivery_decision.InboundDeliveryDecision.evaluate status ⦃ d =>
      ((d = InboundDeliveryDecision.DropQuarantined) ↔ status = some UidQuarantineStatus.Quarantined) ∧
      ((d = InboundDeliveryDecision.DropHarmlessQuarantined) ↔
        status = some UidQuarantineStatus.HarmlessQuarantined) ⦄ := by
  unfold association_state.inbound_delivery_decision.InboundDeliveryDecision.evaluate
  cases status with
  | none => simp [WP.spec_ok]
  | some q => cases q <;> simp [WP.spec_ok]

/- Informal: `is_delivered` holds exactly for `Deliver` (`push(out, env)`, `Handshake.scala:318-320`). -/
theorem inbound_delivery_is_delivered_iff (d : InboundDeliveryDecision) :
    association_state.inbound_delivery_decision.InboundDeliveryDecision.is_delivered d = ok true ↔
      d = InboundDeliveryDecision.Deliver := by
  cases d <;> simp [association_state.inbound_delivery_decision.InboundDeliveryDecision.is_delivered]

-- ============================================================================
-- 10. Heavy hitters and Count-Min Sketch (`remote_heavy_hitters_boundary.qnt`)
-- ============================================================================

/- Informal: `SketchDimensions::new` admits only positive depth and positive power-of-two width. -/
theorem sketch_dimensions_new_valid (depth width : U32) :
    compression_table.sketch_dimensions.SketchDimensions.new depth width ⦃ r =>
      ∀ d, r = some d → 0 < d.depth.val ∧ 0 < d.width.val ∧ d.depth = depth ∧ d.width = width ⦄ := by
  unfold compression_table.sketch_dimensions.SketchDimensions.new
  split
  · simp [WP.spec_ok]
  · split
    · simp [WP.spec_ok]
    · rename_i hdepth hwidth
      step with UScalar.sub_spec as ⟨wm1, _⟩; simp only [lift, bind_ok]
      split
      · simp [WP.spec_ok]
      · simp only [WP.spec_ok, Option.some.injEq]
        intro d hd; subst hd
        exact ⟨by scalar_tac, by scalar_tac, rfl, rfl⟩

/- Informal: every bucket index computed by a validated `SketchDimensions` lies strictly below `width`. -/
theorem sketch_dimensions_bucket_in_bounds (d : SketchDimensions) (hash1 hash2 row : I32) (hw : 0 < d.width.val) :
    compression_table.sketch_dimensions.SketchDimensions.bucket_index d hash1 hash2 row ⦃ b => b.val < d.width.val ⦄ := by
  unfold compression_table.sketch_dimensions.SketchDimensions.bucket_index
  exact bucket_within_width hash1 hash2 row d.width hw

/- Informal: `HeavyHitterCapacity::new` enforces `adjusted_max >= 1`, `table_capacity = 2 * adjusted_max`,
and maps `max = 0` (disabled) to `adjusted_max = 1`. Every id below `max` fits the 16 bits of a table
id (`TagValueMask`, `EnvelopeBufferPool.scala:97`). -/
theorem heavy_hitter_capacity_new_valid (max : U32) :
    compression_table.heavy_hitter_capacity.HeavyHitterCapacity.new max ⦃ r =>
      ∀ c, r = some c →
        0 < c.adjusted_max.val ∧ c.table_capacity.val = 2 * c.adjusted_max.val ∧
        0 < c.table_capacity.val ∧ (max = 0#u32 → c.adjusted_max = 1#u32) ∧
        (max ≠ 0#u32 → c.adjusted_max = max) ∧
        c.max = max ∧ ∀ id < c.max.val, id ≤ 0xFFFF ⦄ := by
  unfold compression_table.heavy_hitter_capacity.HeavyHitterCapacity.new
  unfold compression_table.heavy_hitter_capacity.HeavyHitterCapacity.MAX_SUPPORTED
  step as ⟨lim, hlim⟩
  split
  · simp [WP.spec_ok]
  · rename_i hle
    by_cases hzero : max = 0#u32
    · subst hzero; simp only [↓reduceIte, bind_ok]
      step with UScalar.sub_spec as ⟨am1, _⟩; simp only [lift, bind_ok]
      split
      · simp [WP.spec_ok]
      · step with UScalar.mul_spec as ⟨cap, hcap⟩; simp only [Option.some.injEq]
        intro c hc; subst hc
        exact ⟨by scalar_tac, by scalar_tac, by scalar_tac, rfl, fun h => absurd rfl h, rfl, fun id hid => by scalar_tac⟩
    · simp only [hzero, ↓reduceIte, bind_ok]
      step with UScalar.sub_spec as ⟨am1, _⟩; simp only [lift, bind_ok]
      split
      · simp [WP.spec_ok]
      · step with UScalar.mul_spec as ⟨cap, hcap⟩; simp only [Option.some.injEq]
        intro c hc; subst hc
        exact ⟨by scalar_tac, by scalar_tac, by scalar_tac, False.elim, fun _ => rfl, rfl,
          fun id hid => by scalar_tac⟩

/- Informal: a new entry qualifies iff its weight strictly exceeds `lowest_hitter_weight`;
in particular, zero-weight entries are discarded when `lowest_hitter_weight = 0`. -/
theorem heavy_hitter_qualifies_new_strict (count lowest : I64) :
    compression_table.heavy_hitter_capacity.HeavyHitterCapacity.qualifies_new count lowest =
      ok (decide (count > lowest)) ∧
    compression_table.heavy_hitter_capacity.HeavyHitterCapacity.qualifies_new 0#i64 0#i64 =
      ok false := by
  unfold compression_table.heavy_hitter_capacity.HeavyHitterCapacity.qualifies_new
  exact ⟨rfl, rfl⟩

/- Informal: `HeavyHitterCapacity::hash_slot` always maps into `0..table_capacity`. -/
theorem heavy_hitter_hash_slot_in_bounds (c : HeavyHitterCapacity) (hash_code : I32) (hcap : 0 < c.table_capacity.val) :
    compression_table.heavy_hitter_capacity.HeavyHitterCapacity.hash_slot c hash_code ⦃ s => s.val < c.table_capacity.val ⦄ := by
  unfold compression_table.heavy_hitter_capacity.HeavyHitterCapacity.hash_slot
  simp only [lift, bind_ok]; step with UScalar.rem_spec as ⟨r, hr⟩; scalar_tac

/- Informal: `HeavyHitterCapacity::next_slot` always wraps within `0..table_capacity`. -/
theorem heavy_hitter_next_slot_in_bounds (c : HeavyHitterCapacity) (slot : U32) (hcap : 0 < c.table_capacity.val) :
    compression_table.heavy_hitter_capacity.HeavyHitterCapacity.next_slot c slot ⦃ s => s.val < c.table_capacity.val ⦄ := by
  unfold compression_table.heavy_hitter_capacity.HeavyHitterCapacity.next_slot
  simp only [lift, bind_ok]; step with UScalar.rem_spec as ⟨r, hr⟩; scalar_tac

-- ============================================================================
-- 11. RemoteWatcher domain invariants (`remote_watcher.qnt`)
-- ============================================================================

open remote_watcher.node_reachability
open remote_watcher.unreachable_decision
open remote_watcher.watched_node_state

open remote_watcher.remote_watch_eligibility

/- Apache Pekko v2.0.0 RemoteActorRefProvider.scala:255-268 sets up the daemon and transport.
The eligibility rule is at RemoteActorRefProvider.scala:176-177,315-316. RemoteWatcher.scala:221-288
uses the same permission for adding and removing watches. The contract is
remote_watcher_actor_lifecycle_contract.qnt, `allowed` and `watchRemote`. -/
theorem remote_watch_allowed_iff (cluster permission : Bool) :
    RemoteWatchEligibility.decide cluster permission ⦃ result =>
      result = RemoteWatchEligibility.Allowed ↔ cluster = true ∨ permission = true ⦄ := by
  cases cluster <;> cases permission <;> simp [RemoteWatchEligibility.decide, WP.spec_ok]

/- RemoteWatcher.scala:227-237,249-265 and RemoteActorRefProvider.scala:401-407.
Only a provider outside a cluster without explicit permission must warn and drop the command. -/
theorem remote_watch_denied_iff (cluster permission : Bool) :
    RemoteWatchEligibility.decide cluster permission ⦃ result =>
      result = RemoteWatchEligibility.DeniedOutsideCluster ↔ cluster = false ∧ permission = false ⦄ := by
  cases cluster <;> cases permission <;> simp [RemoteWatchEligibility.decide, WP.spec_ok]

/- Informal: `should_send_heartbeat` returns `false` whenever `watched_count = 0`, and returns
`true` iff the node watches at least one actor and is `Reachable` (`remote_watcher.qnt`:
`monitorsOnlyLiveNodes`). -/
theorem watched_node_heartbeat_eligibility_iff (s : WatchedNodeState) :
    remote_watcher.watched_node_state.WatchedNodeState.should_send_heartbeat s ⦃ b =>
      (s.watched_count = 0#u32 → b = false) ∧
      (b = true ↔ (0 < s.watched_count.val ∧ s.reachability = NodeReachability.Reachable)) ⦄ := by
  unfold remote_watcher.watched_node_state.WatchedNodeState.should_send_heartbeat
  by_cases hpos : s.watched_count > 0#u32
  · cases hr : s.reachability <;> simp only [hpos, ↓reduceIte]
    · refine (WP.spec_ok _).2 ⟨fun h0 => by rw [h0] at hpos; scalar_tac,
        ⟨fun _ => ⟨by scalar_tac, trivial⟩, fun _ => rfl⟩⟩
    · refine (WP.spec_ok _).2 ⟨fun _ => rfl,
        ⟨fun h => Bool.noConfusion h, fun ⟨_, hc⟩ => NodeReachability.noConfusion hc⟩⟩
  · simp only [hpos, ↓reduceIte]
    exact (WP.spec_ok _).2 ⟨fun _ => rfl, ⟨fun h => Bool.noConfusion h, fun ⟨hgt, _⟩ => by scalar_tac⟩⟩

/- Informal: `mark_unreachable` ignores unwatched nodes, emits `AddressTerminated` once on the
`Reachable -> Unreachable` transition (triggering quarantine iff `has_known_uid`), and suppresses
duplicate emissions on subsequent reap cycles (`remote_watcher.qnt`: `reportsOnce`). -/
theorem watched_node_unreachable_emits_once
    (s : WatchedNodeState) (has_uid : Bool) :
    (s.watched_count = 0#u32 →
      remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable s has_uid ⦃ r =>
        r.1 = s ∧ r.2 = UnreachableDecision.IgnoredUnwatched ⦄) ∧
    (s.watched_count ≠ 0#u32 → s.reachability = NodeReachability.Reachable →
      remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable s has_uid ⦃ r =>
        r.1.watched_count = s.watched_count ∧
        r.1.reachability = NodeReachability.Unreachable ∧
        r.2 = UnreachableDecision.EmitAddressTerminated has_uid ∧
        remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable r.1 has_uid ⦃ r2 =>
          r2.1 = r.1 ∧ r2.2 = UnreachableDecision.AlreadyUnreachable ⦄ ⦄) ∧
    (s.watched_count ≠ 0#u32 → s.reachability = NodeReachability.Unreachable →
      remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable s has_uid ⦃ r =>
        r.1 = s ∧ r.2 = UnreachableDecision.AlreadyUnreachable ⦄) := by
  refine ⟨?_, ?_, ?_⟩
  · intro h0; unfold remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable; simp [h0, WP.spec_ok]
  · intro hne hr
    unfold remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable
    simp only [hne, hr, ↓reduceIte]
    refine (WP.spec_ok _).2 ⟨rfl, rfl, rfl, ?_⟩
    simp [hne, WP.spec_ok]
  · intro hne hq; unfold remote_watcher.watched_node_state.WatchedNodeState.mark_unreachable; simp [hne, hq, WP.spec_ok]

/- Informal: `register_watch` saturating-increments `watched_count` (`≥ 1`). The first watch makes the
node `Reachable`, and a further one keeps its reachability (`RemoteWatcher.scala:239-247`,
`remote_watcher.qnt`: `onlyFirstWatchForgets`). -/
theorem watched_node_first_watch_starts_over (s : WatchedNodeState) :
    remote_watcher.watched_node_state.WatchedNodeState.register_watch s ⦃ r =>
      1 ≤ r.watched_count.val ∧
      (s.watched_count = 0#u32 → r.reachability = NodeReachability.Reachable) ∧
      (s.watched_count ≠ 0#u32 → r.reachability = s.reachability) ⦄ := by
  unfold remote_watcher.watched_node_state.WatchedNodeState.register_watch
  by_cases h0 : s.watched_count = 0#u32
  · simp only [h0, ↓reduceIte, lift, bind_ok]
    exact (WP.spec_ok _).2 ⟨u32_saturating_add_one_pos 0#u32, fun _ => rfl, fun h => absurd rfl h⟩
  · simp only [h0, ↓reduceIte, lift, bind_ok]
    exact (WP.spec_ok _).2 ⟨u32_saturating_add_one_pos s.watched_count, fun h => h.elim, fun _ => rfl⟩

/- Informal: `unregister_watch` decrements a positive `watched_count`, reports whether it removed the
last watch, and never changes the reachability (`RemoteWatcher.scala:284-288`). -/
theorem watched_node_unregister_keeps_reachability (s : WatchedNodeState) :
    (s.watched_count = 0#u32 →
      remote_watcher.watched_node_state.WatchedNodeState.unregister_watch s ⦃ r =>
        r.1 = s ∧ r.2 = false ⦄) ∧
    (s.watched_count ≠ 0#u32 →
      remote_watcher.watched_node_state.WatchedNodeState.unregister_watch s ⦃ r =>
        r.1.watched_count.val = s.watched_count.val - 1 ∧
        r.1.reachability = s.reachability ∧
        (r.2 = true ↔ s.watched_count.val = 1) ⦄) := by
  refine ⟨?_, ?_⟩
  · intro h0
    unfold remote_watcher.watched_node_state.WatchedNodeState.unregister_watch
    simp [h0, WP.spec_ok]
  · intro hne
    unfold remote_watcher.watched_node_state.WatchedNodeState.unregister_watch
    have hpos : 0 < s.watched_count.val := by scalar_tac
    simp only [hne, ↓reduceIte]
    step with UScalar.sub_spec as ⟨d, hd⟩
    refine ⟨by scalar_tac, ?_⟩
    rw [decide_eq_true_iff]
    constructor <;> intro h <;> scalar_tac

/- Informal: an instrument has an identifier exactly when the five-bit key holds it. -/
theorem instrument_id_new_spec (v : U8) :
    instrument_metadata.instrument_id.InstrumentId.new v ⦃ o =>
      (v.val ≤ 31 → o = some v) ∧ (31 < v.val → o = none) ⦄ := by
  unfold instrument_metadata.instrument_id.InstrumentId.new
  split <;> simp_all [instrument_metadata.instrument_id.InstrumentId.MAX]

theorem metadata_length_limit :
    instrument_metadata.metadata_entry.MetadataEntry.LENGTH_LIMIT.val = 67108864 := by
  simp [instrument_metadata.metadata_entry.MetadataEntry.LENGTH_LIMIT]

/- Informal: an entry keeps its identifier and the lowest 26 bits of any length, as `combineKeyLength`
masks it (`RemoteInstrument.scala:436-437`). -/
theorem metadata_entry_new_spec (id : U8) (length : U32) :
    instrument_metadata.metadata_entry.MetadataEntry.new id length ⦃ e =>
      e.id = id ∧ e.length.val = length.val % 2^26 ⦄ := by
  unfold instrument_metadata.metadata_entry.MetadataEntry.new
  have hlim := metadata_length_limit
  step as ⟨ cut, hcut ⟩
  simp [hcut, hlim]

/- Informal: a word below `2^31` splits into one identifier and one length, and no other word is an
entry. -/
theorem metadata_entry_from_word_spec (word : U32) :
    instrument_metadata.metadata_entry.MetadataEntry.from_word word ⦃ o =>
      (∀ e, o = some e → e.id.val ≤ 31 ∧ e.length.val < 67108864 ∧
        word.val = e.id.val * 67108864 + e.length.val) ∧
      (o = none → 2147483648 ≤ word.val) ⦄ := by
  unfold instrument_metadata.metadata_entry.MetadataEntry.from_word
  have hlim := metadata_length_limit
  step as ⟨ key, hkey ⟩
  have hsmall : key.val < 256 := by scalar_tac
  have hcast : (UScalar.cast .U8 key).val = key.val := by
    simp [UScalar.cast_val_eq, Nat.mod_eq_of_lt hsmall]
  simp only [lift, bind_ok]
  step with instrument_id_new_spec as ⟨ o, hsome, hnone ⟩
  by_cases h : key.val ≤ 31
  · rw [hsome (by scalar_tac)]
    simp only
    step as ⟨ rest, hrest ⟩
    rw [hlim] at hkey hrest
    constructor
    · intro e he
      simp only [Option.some.injEq] at he
      subst he
      simp only [hcast]
      scalar_tac
    · simp
  · rw [hnone (by scalar_tac)]
    simp
    scalar_tac

/- Informal: an entry survives the wire: its word is read back as the same entry. -/
theorem metadata_entry_round_trip (e : instrument_metadata.metadata_entry.MetadataEntry)
    (hid : e.id.val ≤ 31) (hlen : e.length.val < 67108864) :
    instrument_metadata.metadata_entry.MetadataEntry.word e ⦃ w =>
      instrument_metadata.metadata_entry.MetadataEntry.from_word w ⦃ o => o = some e ⦄ ⦄ := by
  unfold instrument_metadata.metadata_entry.MetadataEntry.word
  have hlim := metadata_length_limit
  simp only [instrument_metadata.instrument_id.InstrumentId.value, lift, bind_ok]
  have hcast : (UScalar.cast .U32 e.id).val = e.id.val := by
    simp [UScalar.cast_val_eq]
    scalar_tac
  step as ⟨ high, hhigh ⟩
  rw [hlim, hcast] at hhigh
  step as ⟨ w, hw ⟩
  step with metadata_entry_from_word_spec as ⟨ o, hsome, hnone ⟩
  cases o with
  | none => exact absurd (hnone rfl) (by scalar_tac)
  | some back =>
    obtain ⟨ _, _, hword ⟩ := hsome back rfl
    have hkey : back.id = e.id := UScalar.val_eq_imp _ _ (by scalar_tac)
    have hlength : back.length = e.length := UScalar.val_eq_imp _ _ (by scalar_tac)
    cases back
    cases e
    simp_all

/- Informal: the data of an entry never leaves the container, and only an entry that would leave it
has no end. -/
theorem metadata_entry_data_end_spec (e : instrument_metadata.metadata_entry.MetadataEntry)
    (start limit : Usize) :
    instrument_metadata.metadata_entry.MetadataEntry.data_end e start limit ⦃ o =>
      (∀ n, o = some n → n.val = start.val + e.length.val ∧ n.val ≤ limit.val) ∧
      (o = none → limit.val < start.val + e.length.val) ⦄ := by
  unfold instrument_metadata.metadata_entry.MetadataEntry.data_end
  have hcast : (UScalar.cast .Usize e.length).val = e.length.val := by
    have hbound : e.length.val ≤ Usize.max := by scalar_tac
    simp only [UScalar.cast_val_eq]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  simp only [lift, bind_ok]
  split
  · step as ⟨ room, hroom ⟩
    split
    · step as ⟨ n, hn ⟩
      constructor
      · intro back hback
        simp only [Option.some.injEq] at hback
        subst hback
        scalar_tac
      · simp
    · simp
      scalar_tac
  · simp
    scalar_tac

/- Informal: equal identifiers are paired, and otherwise the smaller one is skipped, so neither
sorted list is passed over before its partner had a chance. -/
theorem entry_match_decide_spec (l e : U8) :
    instrument_metadata.entry_match.EntryMatch.decide l e ⦃ o =>
      (o = .Read ↔ l.val = e.val) ∧ (o = .SkipLocal ↔ l.val < e.val) ∧
      (o = .SkipEntry ↔ e.val < l.val) ⦄ := by
  unfold instrument_metadata.entry_match.EntryMatch.decide
  simp only [instrument_metadata.instrument_id.InstrumentId.value, bind_ok]
  split <;> [skip; split] <;> simp <;> scalar_tac

-- ============================================================================
-- Unified Artery Outbound Routing & Quarantine Piercing (`remote_unified_association_contract.qnt`)
-- Pekko v2.0.0: `Association.scala:332-343,398-508`
-- ============================================================================

abbrev OutboundMessageKind := association_state.outbound_message_kind.OutboundMessageKind
open association_state.outbound_send_decision (OutboundSendDecision)

/- Informal: only ControlMessage, ClearSystemMessageDelivery, and ActorSelection messages
pierce a quarantined association (`Association.scala:332-343,398-404`). -/
theorem outbound_message_kind_pierces_quarantine_spec (k : OutboundMessageKind) :
    association_state.outbound_message_kind.OutboundMessageKind.pierces_quarantine k =
      ok (match k with
        | .ControlMessage | .ClearSystemMessageDelivery
        | .ActorSelectionPriority | .ActorSelectionOrdinary => true
        | .SystemMessage | .DaemonMsgCreate | .UserMessage => false) := by
  cases k <;> rfl

/- Informal: when an association is quarantined, SystemMessage, DaemonMsgCreate, and UserMessage
are always dropped regardless of destination policy or lane count (`Association.scala:401,474-480`). -/
theorem outbound_send_quarantined_drops_non_piercing
    (k : OutboundMessageKind)
    (hnp : k = .SystemMessage ∨ k = .DaemonMsgCreate ∨ k = .UserMessage)
    (is_priority large_enabled is_large : Bool) (lanes : Usize) (hash : U64) :
    association_state.outbound_send_decision.OutboundSendDecision.evaluate
      k true is_priority large_enabled is_large lanes hash =
      ok .DropQuarantined := by
  rcases hnp with rfl | rfl | rfl <;>
    simp [association_state.outbound_send_decision.OutboundSendDecision.evaluate,
          association_state.outbound_message_kind.OutboundMessageKind.pierces_quarantine]

/- Informal: ControlMessage, ClearSystemMessageDelivery, and ActorSelectionPriority always route
to the control stream (`streamId = 1`, `queueIndex = 0`), even when quarantined (`Association.scala:332-343,434-459`). -/
theorem outbound_send_control_pierces_quarantine
    (k : OutboundMessageKind)
    (hctrl : k = .ControlMessage ∨ k = .ClearSystemMessageDelivery ∨ k = .ActorSelectionPriority)
    (is_quarantined is_priority large_enabled is_large : Bool) (lanes : Usize) (hash : U64) :
    association_state.outbound_send_decision.OutboundSendDecision.evaluate
      k is_quarantined is_priority large_enabled is_large lanes hash =
      ok (.Route 1#u8 0#usize) := by
  rcases hctrl with rfl | rfl | rfl <;> cases is_quarantined <;>
    simp [association_state.outbound_send_decision.OutboundSendDecision.evaluate,
          association_state.outbound_message_kind.OutboundMessageKind.pierces_quarantine,
          association_state.outbound_send_decision.OutboundSendDecision.CONTROL_STREAM_ID,
          association_state.outbound_send_decision.OutboundSendDecision.CONTROL_QUEUE_INDEX]

/- Informal: non-quarantined UserMessage to a priority destination routes to the control stream,
and non-priority UserMessage to a large destination with large channel enabled routes to the large stream
(`Association.scala:486-494`). -/
theorem outbound_send_user_priority_routes_control
    (large_enabled is_large : Bool) (lanes : Usize) (hash : U64) :
    association_state.outbound_send_decision.OutboundSendDecision.evaluate
      .UserMessage false true large_enabled is_large lanes hash =
      ok (.Route 1#u8 0#usize) := by
  simp [association_state.outbound_send_decision.OutboundSendDecision.evaluate,
        association_state.outbound_send_decision.OutboundSendDecision.CONTROL_STREAM_ID,
        association_state.outbound_send_decision.OutboundSendDecision.CONTROL_QUEUE_INDEX]

theorem outbound_send_user_large_routes_large
    (lanes : Usize) (hash : U64) :
    association_state.outbound_send_decision.OutboundSendDecision.evaluate
      .UserMessage false false true true lanes hash =
      ok (.Route 3#u8 1#usize) := by
  simp [association_state.outbound_send_decision.OutboundSendDecision.evaluate,
        association_state.outbound_send_decision.OutboundSendDecision.LARGE_STREAM_ID,
        association_state.outbound_send_decision.OutboundSendDecision.LARGE_QUEUE_INDEX]

/- Informal: non-quarantined SystemMessage and DaemonMsgCreate route to the control stream
(`streamId = 1`, `queueIndex = 0`) (`Association.scala:429-466`). -/
theorem outbound_send_non_quarantined_system_and_daemon_routes_control
    (k : OutboundMessageKind)
    (hk : k = .SystemMessage ∨ k = .DaemonMsgCreate)
    (is_priority large_enabled is_large : Bool) (lanes : Usize) (hash : U64) :
    association_state.outbound_send_decision.OutboundSendDecision.evaluate
      k false is_priority large_enabled is_large lanes hash =
      ok (.Route 1#u8 0#usize) := by
  rcases hk with rfl | rfl <;>
    simp [association_state.outbound_send_decision.OutboundSendDecision.evaluate,
          association_state.outbound_send_decision.OutboundSendDecision.CONTROL_STREAM_ID,
          association_state.outbound_send_decision.OutboundSendDecision.CONTROL_QUEUE_INDEX]

/- Informal: `select_lane` returns 0 whenever `outbound_lanes ≤ 1`, and otherwise returns
`lane_hash % outbound_lanes`, strictly below `outbound_lanes` (`Association.scala:448-451,496-499`). -/
theorem outbound_send_select_lane_spec (lanes : Usize) (hash : U64) :
    association_state.outbound_send_decision.OutboundSendDecision.select_lane lanes hash ⦃ l =>
      (lanes.val ≤ 1 → l.val = 0) ∧
      (1 < lanes.val → l.val = hash.val % lanes.val ∧ l.val < lanes.val) ⦄ := by
  unfold association_state.outbound_send_decision.OutboundSendDecision.select_lane
  split
  · have hle : lanes.val ≤ 1 := by scalar_tac
    simp only [WP.spec_ok]
    exact ⟨fun _ => rfl, fun hgt => absurd hle (by scalar_tac)⟩
  · simp only [lift, bind_ok]
    have hgt : 1 < lanes.val := by scalar_tac
    have hcast64 : (UScalar.cast .U64 lanes).val = lanes.val := by
      simp only [UScalar.cast_val_eq]
      have hmax : Usize.max ≤ U64.max := by rcases Usize.bounds_eq with h | h <;> scalar_tac
      have hle : lanes.val ≤ Usize.max := by scalar_tac
      refine Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.le_trans hle hmax) ?_)
      rw [UScalarTy.U64_numBits_eq]
      scalar_tac
    step as ⟨ rem, hrem ⟩
    simp only [hcast64] at hrem
    have hlt : rem.val < lanes.val := by
      rw [hrem]
      exact Nat.mod_lt _ (by scalar_tac)
    have hcast_usize : (UScalar.cast .Usize rem).val = rem.val := by
      simp only [UScalar.cast_val_eq]
      exact Nat.mod_eq_of_lt (by scalar_tac)
    exact ⟨fun hle => absurd hgt (by scalar_tac), fun _ =>
      ⟨hcast_usize.trans hrem, hcast_usize ▸ hlt⟩⟩

/- The ordinary lane that `Association.scala:448-451,496-499` selects: `0` for at most one lane,
and `hash % lanes` otherwise. -/
def ordinaryLane (lanes : Usize) (hash : U64) : ℕ :=
  if lanes.val ≤ 1 then 0 else hash.val % lanes.val

/- What routing to an ordinary lane has to do for every lane count: stream `2` with queue index
`2 + lane` (`OrdinaryQueueIndex + lane`) when a `usize` can hold that index, and an overflow
failure, never a wrapped index that names another queue, when it cannot. -/
def RoutesOrdinary (r : Result OutboundSendDecision) (lanes : Usize) (hash : U64) : Prop :=
  (2 + ordinaryLane lanes hash ≤ Usize.max →
    ∃ q : Usize, r = ok (.Route 2#u8 q) ∧ q.val = 2 + ordinaryLane lanes hash) ∧
  (Usize.max < 2 + ordinaryLane lanes hash → r = fail .integerOverflow)

theorem ordinary_route_spec (lanes : Usize) (hash : U64) :
    RoutesOrdinary (do
      let lane ← OutboundSendDecision.select_lane lanes hash
      let i ← OutboundSendDecision.ORDINARY_QUEUE_INDEX + lane
      ok (.Route OutboundSendDecision.ORDINARY_STREAM_ID i)) lanes hash := by
  obtain ⟨l, hsel, hl0, hlgt⟩ := ok_of_spec (outbound_send_select_lane_spec lanes hash)
  have hl : l.val = ordinaryLane lanes hash := by
    unfold ordinaryLane
    split
    · exact hl0 (by assumption)
    · exact (hlgt (by scalar_tac)).1
  unfold RoutesOrdinary
  rw [← hl]
  simp only [hsel, bind_ok, OutboundSendDecision.ORDINARY_QUEUE_INDEX,
    OutboundSendDecision.ORDINARY_STREAM_ID]
  constructor
  · intro hle
    obtain ⟨q, hq, hqv⟩ := ok_of_spec (Usize.add_spec (x := 2#usize) (y := l) (by scalar_tac))
    exact ⟨q, by simp [hq], by scalar_tac⟩
  · intro hgt
    have hadd : (2#usize + l : Result Usize) = fail .integerOverflow := by
      change UScalar.add 2#usize l = _
      unfold UScalar.add UScalar.tryMk UScalar.tryMkOpt
      rw [dite_eq_right (by simp only [UScalar.check_bounds, decide_eq_true_eq]; scalar_tac)]
      rfl
    simp [hadd]

/- Informal: ActorSelectionOrdinary pierces quarantine and routes to its ordinary lane, whatever the
quarantine state, the destination policy, and the lane count (`Association.scala:401,442-454`). -/
theorem outbound_send_actor_selection_ordinary_routes
    (is_quarantined is_priority large_enabled is_large : Bool) (lanes : Usize) (hash : U64) :
    RoutesOrdinary (OutboundSendDecision.evaluate .ActorSelectionOrdinary
      is_quarantined is_priority large_enabled is_large lanes hash) lanes hash := by
  cases is_quarantined
  · exact ordinary_route_spec lanes hash
  · simpa only [OutboundSendDecision.evaluate, ↓reduceIte, bind_ok,
      association_state.outbound_message_kind.OutboundMessageKind.pierces_quarantine]
      using ordinary_route_spec lanes hash

/- Informal: non-quarantined, non-priority UserMessage that does not use the large-message stream
routes to its ordinary lane, whatever the lane count (`Association.scala:495-500`). -/
theorem outbound_send_user_ordinary_routes
    (large_enabled is_large : Bool) (hnotlarge : (large_enabled && is_large) = false)
    (lanes : Usize) (hash : U64) :
    RoutesOrdinary (OutboundSendDecision.evaluate .UserMessage
      false false large_enabled is_large lanes hash) lanes hash := by
  cases large_enabled <;> cases is_large
  · exact ordinary_route_spec lanes hash
  · exact ordinary_route_spec lanes hash
  · exact ordinary_route_spec lanes hash
  · simp at hnotlarge

/- Informal: the flush waits for a system no longer exactly when nothing is owed after this
acknowledgement (`FlushOnShutdown.scala:83-88`). -/
theorem owed_acks_after_ack_none_iff (owed : flush.owed_acks.OwedAcks) :
    flush.owed_acks.OwedAcks.after_ack owed = ok none ↔ ((UScalar.val owed : Int) - 1 ≤ 0) := by
  unfold flush.owed_acks.OwedAcks.after_ack
  split
  · constructor
    · intro _; scalar_tac
    · intro _; rfl
  · obtain ⟨rest, hrest, hval⟩ := ok_of_spec (U32.sub_spec (x := owed) (y := 1#u32) (by scalar_tac))
    simp only [hrest, bind_ok]
    constructor
    · intro h; simp at h
    · intro _; scalar_tac

/- Informal: above that, the system owes exactly one acknowledgement less, and still at least one. -/
theorem owed_acks_after_ack_some (owed : flush.owed_acks.OwedAcks)
    (h : 0 < (UScalar.val owed : Int) - 1) :
    ∃ rest : U32, flush.owed_acks.OwedAcks.after_ack owed = ok (some rest)
      ∧ (rest.val : Int) = (UScalar.val owed : Int) - 1 := by
  unfold flush.owed_acks.OwedAcks.after_ack
  split
  · exfalso; scalar_tac
  · obtain ⟨rest, hrest, hval⟩ := ok_of_spec (U32.sub_spec (x := owed) (y := 1#u32) (by scalar_tac))
    exact ⟨rest, by simp [hrest], by scalar_tac⟩

/- Informal: a firing is stale unless the timer that has the key is the schedule that sent it
(`GraphStage.scala:1969-1974`). -/
theorem firing_verdict_stale_iff (active : Option U64) (fired : U64) (repeating : Bool) :
    timer.firing_verdict.FiringVerdict.of active fired repeating = ok .Stale ↔ active ≠ some fired := by
  unfold timer.firing_verdict.FiringVerdict.of
  cases active with
  | none => simp
  | some id => by_cases h : id = fired <;> cases repeating <;> simp [h]

/- Informal: a firing that is not stale and does not repeat is the last one, and frees the key
(`GraphStage.scala:1970-1972`). -/
theorem firing_verdict_last_iff (active : Option U64) (fired : U64) (repeating : Bool) :
    timer.firing_verdict.FiringVerdict.of active fired repeating = ok .Last ↔
      active = some fired ∧ repeating = false := by
  unfold timer.firing_verdict.FiringVerdict.of
  cases active with
  | none => simp
  | some id => by_cases h : id = fired <;> cases repeating <;> simp [h]

/- Informal: a repeating timer keeps its key after a firing that is not stale. -/
theorem firing_verdict_repeats_iff (active : Option U64) (fired : U64) (repeating : Bool) :
    timer.firing_verdict.FiringVerdict.of active fired repeating = ok .Repeats ↔
      active = some fired ∧ repeating = true := by
  unfold timer.firing_verdict.FiringVerdict.of
  cases active with
  | none => simp
  | some id => by_cases h : id = fired <;> cases repeating <;> simp [h]

/-- The least interval that `recordInterval` warns of: `acceptableHeartbeatPauseMillis / 3 * 2` on whole
milliseconds (`PhiAccrualFailureDetector.scala:171`). -/
def warningLimit (pause : Nat) : Nat := pause / 3 * 2

/- Informal: every interval gets the verdict of `heartbeat` and `recordInterval`, whatever the four inputs
are, and the calculation of the limit cannot overflow (`PhiAccrualFailureDetector.scala:152-180`). -/
theorem heartbeat_interval_verdict_spec (available stream : Bool) (interval : U64) (pause : U128) :
    failure_detector.heartbeat_interval_verdict.HeartbeatIntervalVerdict.of available stream interval pause =
      ok (if available = false then .Excluded
        else if stream = true ∧ warningLimit pause.val ≤ interval.val then .RecordedWithWarning
        else .Recorded) := by
  unfold failure_detector.heartbeat_interval_verdict.HeartbeatIntervalVerdict.of warningLimit
  obtain ⟨third, hthird, hthird_val⟩ := ok_of_spec (U128.div_spec pause (y := 3#u128) (by scalar_tac))
  obtain ⟨limit, hlimit, hlimit_val⟩ := ok_of_spec (U128.mul_spec (x := third) (y := 2#u128) (by scalar_tac))
  have hlimit_nat : limit.val = pause.val / 3 * 2 := by scalar_tac
  cases available <;> cases stream <;> simp [lift, hthird, hlimit, hlimit_nat]
  split <;> rfl

/- Informal: only the interval that ends an outage stays out of the history
(`PhiAccrualFailureDetector.scala:155-159`). -/
theorem heartbeat_interval_excluded_iff (available stream : Bool) (interval : U64) (pause : U128) :
    failure_detector.heartbeat_interval_verdict.HeartbeatIntervalVerdict.of available stream interval pause =
      ok .Excluded ↔ available = false := by
  rw [heartbeat_interval_verdict_spec]
  cases available <;> simp
  split <;> simp

/- Informal: a warning needs an available resource, an event stream, and an interval of at least the limit
(`PhiAccrualFailureDetector.scala:156,171`). -/
theorem heartbeat_interval_warns_iff (available stream : Bool) (interval : U64) (pause : U128) :
    failure_detector.heartbeat_interval_verdict.HeartbeatIntervalVerdict.of available stream interval pause =
      ok .RecordedWithWarning ↔
        available = true ∧ stream = true ∧ pause.val / 3 * 2 ≤ interval.val := by
  rw [heartbeat_interval_verdict_spec]
  cases available <;> cases stream <;> simp [warningLimit]

/- Informal: an available resource without a warning still has its interval recorded
(`PhiAccrualFailureDetector.scala:156-157,179`). -/
theorem heartbeat_interval_recorded_iff (available stream : Bool) (interval : U64) (pause : U128) :
    failure_detector.heartbeat_interval_verdict.HeartbeatIntervalVerdict.of available stream interval pause =
      ok .Recorded ↔ available = true ∧ (stream = false ∨ interval.val < pause.val / 3 * 2) := by
  rw [heartbeat_interval_verdict_spec]
  cases available <;> cases stream <;> simp [warningLimit]

/- Informal: the division comes first, so the limit is even, is never above two thirds of the pause, and misses
them by less than two milliseconds (`PhiAccrualFailureDetector.scala:171`). -/
theorem warning_limit_bounds (pause : Nat) :
    warningLimit pause % 2 = 0 ∧ 3 * warningLimit pause ≤ 2 * pause ∧ 2 * pause < 3 * warningLimit pause + 6 := by
  unfold warningLimit
  refine ⟨by simp, ?_, ?_⟩ <;> scalar_tac

/- Informal: with a pause below three milliseconds every recorded interval warns, even one of zero
(`PhiAccrualFailureDetector.scala:171`). -/
theorem heartbeat_interval_short_pause_always_warns (interval : U64) (pause : U128) (short : pause.val < 3) :
    failure_detector.heartbeat_interval_verdict.HeartbeatIntervalVerdict.of true true interval pause =
      ok .RecordedWithWarning := by
  rw [heartbeat_interval_warns_iff]
  exact ⟨rfl, rfl, by rw [Nat.div_eq_of_lt short]; exact Nat.zero_le _⟩

/-- The predicates of the `requiring` and `require` checks (`ArterySettings.scala:49-296`): `_ > limit`,
`_ >= least`, `_ < limit`, and `least <= _ && _ <= most`. -/
def Allowed (bound : settings.setting_bound.SettingBound) (value : Nat) : Prop :=
  match bound with
  | .MoreThan limit => limit.val < value
  | .AtLeast least => least.val ≤ value
  | .LessThan limit => value < limit.val
  | .Within least most => least.val ≤ value ∧ value ≤ most.val

/- Informal: a bound gives an answer for every value, and admits exactly the values of its check. -/
theorem setting_bound_admits_iff (bound : settings.setting_bound.SettingBound) (value : U128) :
    ∃ admitted : Bool, settings.setting_bound.SettingBound.admits bound value = ok admitted
      ∧ (admitted = true ↔ Allowed bound value.val) := by
  cases bound with
  | MoreThan limit => exact ⟨_, rfl, by simp only [decide_eq_true_eq, Allowed]; scalar_tac⟩
  | AtLeast least => exact ⟨_, rfl, by simp only [decide_eq_true_eq, Allowed]; scalar_tac⟩
  | LessThan limit => exact ⟨_, rfl, by simp only [decide_eq_true_eq, Allowed]; scalar_tac⟩
  | Within least most =>
    unfold settings.setting_bound.SettingBound.admits
    by_cases h : least ≤ value
    · exact ⟨_, by simp [h]; rfl, by simp only [decide_eq_true_eq, Allowed]; scalar_tac⟩
    · exact ⟨false, by simp [h], by simp only [Allowed]; constructor <;> intro _ <;> scalar_tac⟩

/-- The two references that serve one request only: the address of the answer to an ask here, and one
below `/temp` elsewhere (`ActorRef.scala:222-229`). -/
inductive ServesOneRequest : ResolvedReference → Prop
  | askReply : ServesOneRequest (.Local true)
  | belowTemp : ServesOneRequest (.Remote true)

/- Informal: `isTemporaryRef` holds for exactly those two (`ActorRef.scala:222-229`). -/
theorem resolved_reference_temporary_iff (reference : ResolvedReference) :
    resolved_reference.ResolvedReference.is_temporary reference = ok true ↔
      ServesOneRequest reference := by
  constructor
  · intro h
    cases reference with
    | EmptyLocal => simp [resolved_reference.ResolvedReference.is_temporary] at h
    | Local isAskReply =>
      cases isAskReply
      · simp [resolved_reference.ResolvedReference.is_temporary] at h
      · exact .askReply
    | Remote isBelowTemp =>
      cases isBelowTemp
      · simp [resolved_reference.ResolvedReference.is_temporary] at h
      · exact .belowTemp
  · rintro (_ | _) <;> simp [resolved_reference.ResolvedReference.is_temporary]

/- Informal: the cache decides for every reference, and keeps it exactly when it leads to an actor and
serves more than one request (`ActorRefResolveCache.scala:109-115`). -/
theorem resolved_reference_cacheable_iff (reference : ResolvedReference) :
    ∃ kept, resolved_reference.ResolvedReference.is_cacheable reference = ok kept ∧
      (kept = true ↔ reference ≠ .EmptyLocal ∧ ¬ ServesOneRequest reference) := by
  cases reference with
  | EmptyLocal =>
    exact ⟨false, by simp [resolved_reference.ResolvedReference.is_cacheable], by simp⟩
  | Local isAskReply =>
    refine ⟨!isAskReply, by cases isAskReply <;> simp [resolved_reference.ResolvedReference.is_cacheable,
      resolved_reference.ResolvedReference.is_temporary], ?_⟩
    cases isAskReply
    · exact ⟨fun _ => ⟨by simp, by rintro ⟨⟩⟩, fun _ => rfl⟩
    · exact ⟨by simp, fun h => absurd .askReply h.2⟩
  | Remote isBelowTemp =>
    refine ⟨!isBelowTemp, by cases isBelowTemp <;> simp [resolved_reference.ResolvedReference.is_cacheable,
      resolved_reference.ResolvedReference.is_temporary], ?_⟩
    cases isBelowTemp
    · exact ⟨fun _ => ⟨by simp, by rintro ⟨⟩⟩, fun _ => rfl⟩
    · exact ⟨by simp, fun h => absurd .belowTemp h.2⟩

-- ============================================================================
-- Hash of a path in the resolve cache (Pekko v2.0.0: `Unsafe.java:111-145`)
-- The definitions below restate the Java method on 64-bit words, statement by statement.
-- ============================================================================

/-- `str.getBytes(US_ASCII)` of one character (`Unsafe.java:130`): the character itself up to 127,
and `?` (63) for every other one. -/
def javaAsciiByte (codePoint : Nat) : BitVec 8 :=
  if codePoint ≤ 127 then BitVec.ofNat 8 codePoint else 63#8

/-- The loop body of `fastHash` on `(s0, s1)` (`Unsafe.java:132-140`). Java widens the byte with its
sign, `<<` and `>>>` are the logical shifts. -/
def javaRound (state : BitVec 64 × BitVec 64) (byte : BitVec 8) : BitVec 64 × BitVec 64 :=
  let x := state.1 ^^^ byte.signExtend 64
  let y := state.2
  let s0 := y
  let x := x ^^^ x <<< 23
  let y := y ^^^ y >>> 26
  let x := x ^^^ x >>> 17
  (s0, x ^^^ y)

/-- `fastHash` of the encoded path (`Unsafe.java:111-145`); `(int)` keeps the 32 lowest bits. -/
def javaFastHash (bytes : List (BitVec 8)) : BitVec 32 :=
  let state := bytes.foldl javaRound (391408#64, 601258#64)
  (state.1 + state.2).setWidth 32

/-- The two words of a state. -/
def pathHashWords (state : PathHash) : BitVec 64 × BitVec 64 := (state.s0.bv, state.s1.bv)

/- Informal: every number has a byte, the one that the US-ASCII encoder of Java writes. -/
theorem path_hash_us_ascii_spec (codePoint : U32) :
    path_hash.PathHash.us_ascii codePoint ⦃ byte => byte.bv = javaAsciiByte codePoint.val ⦄ := by
  unfold path_hash.PathHash.us_ascii javaAsciiByte
  split
  · rename_i h
    have hle : codePoint.val ≤ 127 := by scalar_tac
    simp only [WP.spec_ok, hle, ite_true]
    apply BitVec.eq_of_toNat_eq
    simp [UScalar.cast_bv_eq]
  · rename_i h
    have hgt : ¬ codePoint.val ≤ 127 := by scalar_tac
    simp only [WP.spec_ok, hgt, ite_false]
    rfl

/- Informal: the encoder writes no byte with a sign, so widening with the sign adds zeros only. -/
theorem java_ascii_byte_unsigned (codePoint : Nat) :
    (javaAsciiByte codePoint).signExtend 64 = (javaAsciiByte codePoint).setWidth 64 := by
  apply BitVec.signExtend_eq_setWidth_of_msb_false
  unfold javaAsciiByte
  split
  · rename_i h
    rw [BitVec.msb_eq_false_iff_two_mul_lt, BitVec.toNat_ofNat, Nat.mod_eq_of_lt (by scalar_tac)]
    scalar_tac
  · decide

/- Informal: from every state and for every number, one step is one turn of the loop of Java. -/
theorem path_hash_with_spec (state : PathHash) (codePoint : U32) :
    path_hash.PathHash.with state codePoint ⦃ next =>
      pathHashWords next = javaRound (pathHashWords state) (javaAsciiByte codePoint.val) ⦄ := by
  unfold path_hash.PathHash.with
  step with path_hash_us_ascii_spec as ⟨ byte, hbyte ⟩
  simp only [lift, bind_ok]
  step as ⟨ left, _, hleft ⟩
  step as ⟨ right, _, hright ⟩
  step as ⟨ old, _, hold ⟩
  simp only [pathHashWords, javaRound, java_ascii_byte_unsigned, UScalar.bv_xor, hold, hright, hleft,
    UScalar.cast_bv_eq, hbyte, Prod.mk.injEq, true_and]
  simp [BitVec.xor_assoc]

/- Informal: a word can be read back from its mix with a shifted copy of itself. -/
theorem xor_shift_left_injective {a b : BitVec 64} (h : a ^^^ a <<< 23 = b ^^^ b <<< 23) : a = b := by
  have back (x : BitVec 64) :
      (x ^^^ x <<< 23) ^^^ (x ^^^ x <<< 23) <<< 23 ^^^ (x ^^^ x <<< 23) <<< 46 = x := by
    ext i hi
    simp only [BitVec.getElem_xor, BitVec.getElem_shiftLeft]
    grind
  rw [← back a, h, back b]

/- Informal: the same for the shift to the right. -/
theorem xor_shift_right_injective {a b : BitVec 64} (h : a ^^^ a >>> 17 = b ^^^ b >>> 17) : a = b := by
  have back (x : BitVec 64) :
      (x ^^^ x >>> 17) ^^^ (x ^^^ x >>> 17) >>> 17 ^^^ (x ^^^ x >>> 17) >>> 34 ^^^
        (x ^^^ x >>> 17) >>> 51 = x := by
    ext i hi
    simp only [BitVec.getElem_xor, BitVec.getElem_ushiftRight, BitVec.getLsbD_xor,
      BitVec.getLsbD_ushiftRight]
    grind
  rw [← back a, h, back b]

/- Informal: a turn of the loop forgets nothing: equal results come from equal second words and from
equal first words after the byte was mixed in. -/
theorem java_round_injective {s t : BitVec 64 × BitVec 64} {b c : BitVec 8}
    (h : javaRound s b = javaRound t c) :
    s.2 = t.2 ∧ s.1 ^^^ b.signExtend 64 = t.1 ^^^ c.signExtend 64 := by
  simp only [javaRound, Prod.mk.injEq] at h
  obtain ⟨ h2, h1 ⟩ := h
  rw [h2] at h1
  exact ⟨ h2, xor_shift_left_injective (xor_shift_right_injective ((BitVec.xor_left_inj _).mp h1)) ⟩

/- Informal: the same character never brings two different states together. -/
theorem path_hash_with_injective (s t next : PathHash) (codePoint : U32)
    (hs : path_hash.PathHash.with s codePoint = ok next)
    (ht : path_hash.PathHash.with t codePoint = ok next) : s = t := by
  have h1 := path_hash_with_spec s codePoint
  have h2 := path_hash_with_spec t codePoint
  rw [hs, WP.spec_ok] at h1
  rw [ht, WP.spec_ok] at h2
  obtain ⟨ hsecond, hfirst ⟩ := java_round_injective (h1.symm.trans h2)
  have hfirst := (BitVec.xor_left_inj _).mp hfirst
  cases s
  cases t
  simp only [pathHashWords] at hfirst hsecond
  simp only [path_hash.PathHash.mk.injEq]
  exact ⟨ (UScalar.eq_equiv_bv_eq _ _).mpr hfirst, (UScalar.eq_equiv_bv_eq _ _).mpr hsecond ⟩

/- Informal: two characters lead to the same state exactly when Java encodes them alike, that is,
when they are the same or neither is told apart from `?`. -/
theorem path_hash_with_separates_ascii (state : PathHash) (c d : U32) :
    path_hash.PathHash.with state c = path_hash.PathHash.with state d ↔
      javaAsciiByte c.val = javaAsciiByte d.val := by
  obtain ⟨ next, hc, hnext ⟩ := ok_of_spec (path_hash_with_spec state c)
  obtain ⟨ other, hd, hother ⟩ := ok_of_spec (path_hash_with_spec state d)
  rw [hc, hd]
  constructor
  · intro h
    rw [ok.injEq] at h
    subst h
    have hmixed := (BitVec.xor_right_inj _).mp (java_round_injective (hnext.symm.trans hother)).2
    rw [java_ascii_byte_unsigned, java_ascii_byte_unsigned] at hmixed
    have hlow := congrArg (BitVec.setWidth 8) hmixed
    rwa [BitVec.setWidth_setWidth_of_le _ (by decide), BitVec.setWidth_setWidth_of_le _ (by decide),
      BitVec.setWidth_eq, BitVec.setWidth_eq] at hlow
  · intro h
    rw [h, ← hother] at hnext
    cases next
    cases other
    simp only [pathHashWords, Prod.mk.injEq] at hnext
    simp only [ok.injEq, path_hash.PathHash.mk.injEq]
    exact ⟨ (UScalar.eq_equiv_bv_eq _ _).mpr hnext.1, (UScalar.eq_equiv_bv_eq _ _).mpr hnext.2 ⟩

/- Informal: for every list of characters, the steps from the empty state and the final sum give the
number that `fastHash` returns for the encoded bytes. -/
theorem path_hash_matches_java (path : List U32) :
    ∃ hash, (path.foldlM path_hash.PathHash.with path_hash.PathHash.EMPTY >>= path_hash.PathHash.value) = ok hash ∧
      hash.bv = javaFastHash (path.map (fun c => javaAsciiByte c.val)) := by
  have steps (path : List U32) : ∀ start : PathHash, ∃ last,
      path.foldlM path_hash.PathHash.with start = ok last ∧
      pathHashWords last = (path.map (fun c => javaAsciiByte c.val)).foldl javaRound (pathHashWords start) := by
    induction path with
    | nil => exact fun start => ⟨ start, rfl, rfl ⟩
    | cons c rest ih =>
      intro start
      obtain ⟨ next, hnext, hwords ⟩ := ok_of_spec (path_hash_with_spec start c)
      obtain ⟨ last, hlast, hrest ⟩ := ih next
      refine ⟨ last, ?_, ?_ ⟩
      · rw [List.foldlM_cons, hnext, bind_tc_ok]
        exact hlast
      · rw [hrest, hwords]
        rfl
  obtain ⟨ last, hlast, hwords ⟩ := steps path path_hash.PathHash.EMPTY
  refine ⟨ UScalar.hcast .I32 (core.num.U64.wrapping_add last.s0 last.s1), ?_, ?_ ⟩
  · rw [hlast, bind_tc_ok]
    simp only [path_hash.PathHash.value, lift, bind_ok]
  · have hempty : pathHashWords path_hash.PathHash.EMPTY = (391408#64, 601258#64) := by
      unfold path_hash.PathHash.EMPTY
      rfl
    rw [hempty] at hwords
    unfold javaFastHash
    rw [← hwords]
    simp [pathHashWords, UScalar.hcast_bv_eq]

-- ============================================================================
-- Adaptive compression hit sampling (`Codecs.scala:396-400,491,580-595`)
-- ============================================================================

private def pekkoSamplingMask (rate : Nat) : Nat :=
  if rate < 1000 then 0
  else if rate < 10000 then 63
  else if rate < 100000 then 127
  else 255

/- Informal: `mask_for_rate` matches Pekko's four-tier adaptive sampling thresholds
(`Codecs.scala:586-589`) over the full `u64` domain. -/
theorem hit_sampler_mask_for_rate_spec (rate : U64) :
    compression_table.hit_sampler.HitSampler.mask_for_rate rate ⦃ mask =>
      mask.val = pekkoSamplingMask rate.val ∧
      (rate.val < 1000 → mask.val = 0) ∧
      (1000 ≤ rate.val ∧ rate.val < 10000 → mask.val = 63) ∧
      (10000 ≤ rate.val ∧ rate.val < 100000 → mask.val = 127) ∧
      (100000 ≤ rate.val → mask.val = 255) ⦄ := by
  unfold compression_table.hit_sampler.HitSampler.mask_for_rate pekkoSamplingMask
  simp only [compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
    compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
    compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_256,
    compression_table.hit_sampler.HitSampler.MASK_NONE,
    compression_table.hit_sampler.HitSampler.MASK_64,
    compression_table.hit_sampler.HitSampler.MASK_128,
    compression_table.hit_sampler.HitSampler.MASK_256]
  split_ifs <;> simp only [WP.spec_ok] <;> refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> scalar_tac

/- Informal: explicit boundary verification at 0, 999, 1000, 1001, 9999, 10000, 10001, 99999,
100000, 100001, and `u64::MAX` (`Codecs.scala:586-589`). -/
theorem hit_sampler_mask_boundaries :
    compression_table.hit_sampler.HitSampler.mask_for_rate 0#u64 = ok 0#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 999#u64 = ok 0#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 1000#u64 = ok 63#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 1001#u64 = ok 63#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 9999#u64 = ok 63#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 10000#u64 = ok 127#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 10001#u64 = ok 127#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 99999#u64 = ok 127#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 100000#u64 = ok 255#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate 100001#u64 = ok 255#u64 ∧
    compression_table.hit_sampler.HitSampler.mask_for_rate core.num.U64.MAX = ok 255#u64 := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.MASK_NONE]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.MASK_NONE]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.MASK_64]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.MASK_64]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.MASK_64]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_256,
      compression_table.hit_sampler.HitSampler.MASK_128]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_256,
      compression_table.hit_sampler.HitSampler.MASK_128]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_256,
      compression_table.hit_sampler.HitSampler.MASK_128]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_256,
      compression_table.hit_sampler.HitSampler.MASK_256]
  · simp [compression_table.hit_sampler.HitSampler.mask_for_rate,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_64,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_128,
      compression_table.hit_sampler.HitSampler.RATE_THRESHOLD_256,
      compression_table.hit_sampler.HitSampler.MASK_256]
  · obtain ⟨ mask, hok, _, _, _, _, hge ⟩ := ok_of_spec (hit_sampler_mask_for_rate_spec core.num.U64.MAX)
    have hmax : core.num.U64.MAX.val = U64.max := by
      simp [core.num.U64.MAX, U64.rMax, U64.max]
      scalar_tac
    have h255 : mask.val = 255 := hge (by rw [hmax]; scalar_tac)
    rw [hok]
    congr 1
    exact UScalar.eq_of_val_eq h255

/- Informal: `rate_per_second` computes `(delta * 10^9) / max(1, elapsed)` saturated to `u64::MAX`
without intermediate overflow (`Codecs.scala:583-584`). -/
theorem hit_sampler_rate_per_second_spec (delta_messages elapsed_nanos : U64) :
    compression_table.hit_sampler.HitSampler.rate_per_second delta_messages elapsed_nanos ⦃ rate =>
      rate.val = min ((delta_messages.val * 1000000000) / (max 1 elapsed_nanos.val)) U64.max ⦄ := by
  unfold compression_table.hit_sampler.HitSampler.rate_per_second
  simp only [compression_table.hit_sampler.HitSampler.NANOS_PER_SECOND, lift, bind_ok]
  have hmax64 : core.num.U64.MAX.val = U64.max := by
    simp [core.num.U64.MAX, U64.rMax, U64.max]
    scalar_tac
  have hmax128 : (UScalar.cast .U128 core.num.U64.MAX).val = U64.max := by
    rw [UScalar.cast_val_eq, hmax64]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  have hdelta_mod : delta_messages.val % 2 ^ UScalarTy.U128.numBits = delta_messages.val :=
    Nat.mod_eq_of_lt (by scalar_tac)
  have hns_mod : (1000000000#u64).val % 2 ^ UScalarTy.U128.numBits = 1000000000 :=
    Nat.mod_eq_of_lt (by scalar_tac)
  by_cases hz : elapsed_nanos = 0#u64
  · subst hz
    simp only [↓reduceIte, bind_ok]
    step as ⟨ prod, hprod ⟩
    step as ⟨ scaled, hscaled ⟩
    simp only [UScalar.cast_val_eq, hdelta_mod, hns_mod] at hprod hscaled
    have hone_mod : (1#u64).val % 2 ^ UScalarTy.U128.numBits = 1 := Nat.mod_eq_of_lt (by scalar_tac)
    rw [hone_mod] at hscaled
    have hval : scaled.val = delta_messages.val * 1000000000 / max 1 (0#u64).val := by
      rw [hscaled, hprod]
      rfl
    split_ifs with hgt
    · simp only [WP.spec_ok]
      have hge : U64.max ≤ scaled.val := by scalar_tac
      rw [← hval, hmax64, Nat.min_eq_right hge]
    · simp only [WP.spec_ok, UScalar.cast_val_eq]
      have hle : scaled.val ≤ U64.max := by scalar_tac
      have hmod : scaled.val % 2 ^ UScalarTy.U64.numBits = scaled.val :=
        Nat.mod_eq_of_lt (by scalar_tac)
      rw [hmod, ← hval, Nat.min_eq_left hle]
  · simp only [hz, ↓reduceIte, bind_ok]
    have hel_pos : 0 < elapsed_nanos.val := by
      have : elapsed_nanos.val ≠ 0 := fun h0 => hz (UScalar.eq_of_val_eq h0)
      scalar_tac
    step as ⟨ prod, hprod ⟩
    step as ⟨ scaled, hscaled ⟩
    simp only [UScalar.cast_val_eq, hdelta_mod, hns_mod] at hprod hscaled
    have hel_mod : elapsed_nanos.val % 2 ^ UScalarTy.U128.numBits = elapsed_nanos.val :=
      Nat.mod_eq_of_lt (by scalar_tac)
    rw [hel_mod] at hscaled
    have hmax_el : max 1 elapsed_nanos.val = elapsed_nanos.val := Nat.max_eq_right hel_pos
    have hval : scaled.val = delta_messages.val * 1000000000 / max 1 elapsed_nanos.val := by
      rw [hscaled, hprod, hmax_el]
    split_ifs with hgt
    · simp only [WP.spec_ok]
      have hge : U64.max ≤ scaled.val := by scalar_tac
      rw [← hval, hmax64, Nat.min_eq_right hge]
    · simp only [WP.spec_ok, UScalar.cast_val_eq]
      have hle : scaled.val ≤ U64.max := by scalar_tac
      have hmod : scaled.val % 2 ^ UScalarTy.U64.numBits = scaled.val :=
        Nat.mod_eq_of_lt (by scalar_tac)
      rw [hmod, ← hval, Nat.min_eq_left hle]

/- Informal: when compression is disabled (`max = 0` / `off`), `should_record` always returns
`false` (`ArterySettings.scala:322-335`). -/
theorem hit_sampler_should_record_disabled (message_count mask : U64) :
    compression_table.hit_sampler.HitSampler.should_record false message_count mask = ok false := by
  rfl

/- Informal: when compression is enabled and the sampling mask is `0`, every message is recorded
(`Codecs.scala:491`). -/
theorem hit_sampler_should_record_unmasked (message_count : U64) :
    compression_table.hit_sampler.HitSampler.should_record true message_count 0#u64 = ok true := by
  unfold compression_table.hit_sampler.HitSampler.should_record
  simp only [↓reduceIte, lift, bind_ok]
  have hzero : (message_count &&& 0#u64) = 0#u64 := by
    apply (UScalar.eq_equiv_bv_eq _ _).mpr
    simp
  simp [hzero]

/- Informal: `on_tick` updates `heavy_hitter_mask` from the message rate over the elapsed window,
anchors `tick_timestamp_nanos` and `tick_message_count`, and preserves `message_count`
(`Codecs.scala:581-595`). -/
theorem hit_sampler_on_tick_spec (s : HitSampler) (now_nanos : U64) :
    compression_table.hit_sampler.HitSampler.on_tick s now_nanos ⦃ s' =>
      s'.message_count = s.message_count ∧
      s'.tick_timestamp_nanos = now_nanos ∧
      s'.tick_message_count = s.message_count ∧
      s'.heavy_hitter_mask.val =
        pekkoSamplingMask
          (min (((s.message_count.val - s.tick_message_count.val) * 1000000000) /
            (max 1 (now_nanos.val - s.tick_timestamp_nanos.val))) U64.max) ⦄ := by
  unfold compression_table.hit_sampler.HitSampler.on_tick
  simp only [lift, bind_ok]
  step with hit_sampler_rate_per_second_spec as ⟨ rate, hrate ⟩
  step with hit_sampler_mask_for_rate_spec as ⟨ mask, hmask, _, _, _, _ ⟩
  rw [hmask, hrate, u64_saturating_sub_val, u64_saturating_sub_val]

/- Informal: `record_message` always succeeds over the full domain, advances `message_count` by
wrapping `+1`, leaves the sampling window and its mask to `on_tick`, and records only when
`enabled = true` (`Codecs.scala:422,491,580-595`). -/
theorem hit_sampler_record_message_spec (s : HitSampler) (enabled : Bool) :
    compression_table.hit_sampler.HitSampler.record_message s enabled ⦃ r =>
      r.1.message_count = core.num.U64.wrapping_add s.message_count 1#u64 ∧
      r.1.heavy_hitter_mask = s.heavy_hitter_mask ∧
      r.1.tick_timestamp_nanos = s.tick_timestamp_nanos ∧
      r.1.tick_message_count = s.tick_message_count ∧
      (r.2 = true → enabled = true) ⦄ := by
  unfold compression_table.hit_sampler.HitSampler.record_message
  simp only [lift, bind_ok]
  cases enabled
  · simp only [hit_sampler_should_record_disabled, bind_ok, WP.spec_ok]
    exact ⟨trivial, trivial, trivial, trivial, fun h => Bool.noConfusion h⟩
  · unfold compression_table.hit_sampler.HitSampler.should_record
    simp only [↓reduceIte, lift, bind_ok, WP.spec_ok]
    exact ⟨trivial, trivial, trivial, trivial, fun _ => trivial⟩

/- Informal: when compression is disabled, `record_message` never returns `true` for any sampler
state. -/
theorem hit_sampler_record_message_disabled (s : HitSampler) :
    compression_table.hit_sampler.HitSampler.record_message s false ⦃ r =>
      r.2 = false ⦄ := by
  step with hit_sampler_record_message_spec s false as ⟨ r, _, _, _, _, hrec ⟩
  cases h : r.2 with
  | false => rfl
  | true => exact Bool.noConfusion (hrec h)

/-- The grounds of `isInAllowList` and `isInAllowListClassName` (`ProtobufSerializer.scala:194-216`): the
name of the class, the name of a direct parent, or a binding to the serializer. -/
def Permitted (standing : allow_list.class_standing.ClassStanding) : Prop :=
  standing.is_listed = true ∨ standing.has_listed_parent = true ∨ standing.is_bound = true

/- Informal: a class is allowed exactly when one of the three grounds holds
(`ProtobufSerializer.scala:194-216`). -/
theorem class_standing_is_allowed_iff (standing : allow_list.class_standing.ClassStanding) :
    ∃ allowed : Bool, allow_list.class_standing.ClassStanding.is_allowed standing = ok allowed
      ∧ (allowed = true ↔ Permitted standing) := by
  obtain ⟨listed, parent, bound⟩ := standing
  unfold allow_list.class_standing.ClassStanding.is_allowed Permitted
  cases listed <;> cases parent <;> cases bound <;> simp

/- Informal: bytes reach a parser exactly when the manifest names an allowed class that has one
(`ProtobufSerializer.scala:132-146,168-177`). So every other manifest is refused. -/
theorem parse_verdict_parses_iff (named : allow_list.manifest_class.ManifestClass) (has_parser : Bool) :
    allow_list.parse_verdict.ParseVerdict.of named has_parser = ok .Parses ↔
      ∃ standing, named = .Known standing ∧ Permitted standing ∧ has_parser = true := by
  rcases named with _ | _ | ⟨listed, parent, bound⟩
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · cases listed <;> cases parent <;> cases bound <;> cases has_parser <;>
      simp [allow_list.parse_verdict.ParseVerdict.of,
        allow_list.class_standing.ClassStanding.is_allowed, Permitted]

/- Informal: the allow list refuses exactly the classes without a ground, whether they have a parser or
not (`ProtobufSerializer.scala:139,168-177`). -/
theorem parse_verdict_not_allowed_iff (named : allow_list.manifest_class.ManifestClass) (has_parser : Bool) :
    allow_list.parse_verdict.ParseVerdict.of named has_parser = ok .NotAllowed ↔
      ∃ standing, named = .Known standing ∧ ¬ Permitted standing := by
  rcases named with _ | _ | ⟨listed, parent, bound⟩
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · cases listed <;> cases parent <;> cases bound <;> cases has_parser <;>
      simp [allow_list.parse_verdict.ParseVerdict.of,
        allow_list.class_standing.ClassStanding.is_allowed, Permitted]

/- Informal: a missing parser shows only for an allowed class (`ProtobufSerializer.scala:139-140`). -/
theorem parse_verdict_no_parser_iff (named : allow_list.manifest_class.ManifestClass) (has_parser : Bool) :
    allow_list.parse_verdict.ParseVerdict.of named has_parser = ok .NoParser ↔
      ∃ standing, named = .Known standing ∧ Permitted standing ∧ has_parser = false := by
  rcases named with _ | _ | ⟨listed, parent, bound⟩
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · cases listed <;> cases parent <;> cases bound <;> cases has_parser <;>
      simp [allow_list.parse_verdict.ParseVerdict.of,
        allow_list.class_standing.ClassStanding.is_allowed, Permitted]

/- Informal: exactly a message without a manifest needs one (`ProtobufSerializer.scala:148-149`). -/
theorem parse_verdict_no_manifest_iff (named : allow_list.manifest_class.ManifestClass) (has_parser : Bool) :
    allow_list.parse_verdict.ParseVerdict.of named has_parser = ok .NoManifest ↔ named = .Absent := by
  rcases named with _ | _ | ⟨listed, parent, bound⟩
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · cases listed <;> cases parent <;> cases bound <;> cases has_parser <;>
      simp [allow_list.parse_verdict.ParseVerdict.of, allow_list.class_standing.ClassStanding.is_allowed]

/- Informal: exactly a name without a class is not found (`Serialization.scala:232-235`). -/
theorem parse_verdict_unknown_class_iff (named : allow_list.manifest_class.ManifestClass) (has_parser : Bool) :
    allow_list.parse_verdict.ParseVerdict.of named has_parser = ok .UnknownClass ↔ named = .Unknown := by
  rcases named with _ | _ | ⟨listed, parent, bound⟩
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · simp [allow_list.parse_verdict.ParseVerdict.of]
  · cases listed <;> cases parent <;> cases bound <;> cases has_parser <;>
      simp [allow_list.parse_verdict.ParseVerdict.of, allow_list.class_standing.ClassStanding.is_allowed]

-- ============================================================================
-- Remote deployment (`remote_daemon_msg_create_contract.qnt`, #2931)
-- ============================================================================

/- Informal: a class is admitted exactly when it is there and the allow list is disabled or has it
(`DaemonMsgCreateSerializer.scala:184-191`, `RemoteDaemon.scala:312-314`). -/
theorem deployment_admitted_iff (is_registered is_allow_list_enabled is_listed : Bool) :
    remote_deployment.deployment_admission.DeploymentAdmission.decide
      is_registered is_allow_list_enabled is_listed = ok .Admitted ↔
      is_registered = true ∧ (is_allow_list_enabled = false ∨ is_listed = true) := by
  unfold remote_deployment.deployment_admission.DeploymentAdmission.decide
  cases is_registered <;> cases is_allow_list_enabled <;> cases is_listed <;> simp

/- Informal: a class that is missing is reported as missing, whatever the allow list says
(`DaemonMsgCreateSerializer.scala:184`). -/
theorem deployment_not_registered_iff (is_registered is_allow_list_enabled is_listed : Bool) :
    remote_deployment.deployment_admission.DeploymentAdmission.decide
      is_registered is_allow_list_enabled is_listed = ok .NotRegistered ↔ is_registered = false := by
  unfold remote_deployment.deployment_admission.DeploymentAdmission.decide
  cases is_registered <;> cases is_allow_list_enabled <;> cases is_listed <;> simp

/- Informal: only an enabled allow list refuses, and only a class that is there and not listed
(`DaemonMsgCreateSerializer.scala:246-256`, `RemoteDaemon.scala:312-314`). -/
theorem deployment_not_allowed_iff (is_registered is_allow_list_enabled is_listed : Bool) :
    remote_deployment.deployment_admission.DeploymentAdmission.decide
      is_registered is_allow_list_enabled is_listed = ok .NotAllowed ↔
      is_registered = true ∧ is_allow_list_enabled = true ∧ is_listed = false := by
  unfold remote_deployment.deployment_admission.DeploymentAdmission.decide
  cases is_registered <;> cases is_allow_list_enabled <;> cases is_listed <;> simp

/- Informal: the arguments are read by serializer id exactly when there is an id and all four fields have
one length (`DaemonMsgCreateSerializer.scala:196-210`). -/
theorem argument_layout_serializer_ids_iff (args manifests serializer_ids has_manifest : Usize) :
    remote_deployment.argument_layout.ArgumentLayout.of
      args manifests serializer_ids has_manifest = ok .SerializerIds ↔
      serializer_ids.val > 0 ∧ args = serializer_ids ∧ manifests = serializer_ids ∧
        has_manifest = serializer_ids := by
  unfold remote_deployment.argument_layout.ArgumentLayout.of
  by_cases hm : manifests = args <;> by_cases hz : serializer_ids = 0#usize <;>
    by_cases hs : serializer_ids = args <;> by_cases hf : has_manifest = args <;>
    simp_all
  scalar_tac

/- Informal: the arguments are read by class name exactly when there is no serializer id and each argument
has a manifest. The flags do not matter then (`DaemonMsgCreateSerializer.scala:211-220`). -/
theorem argument_layout_class_names_iff (args manifests serializer_ids has_manifest : Usize) :
    remote_deployment.argument_layout.ArgumentLayout.of
      args manifests serializer_ids has_manifest = ok .ClassNames ↔
      serializer_ids.val = 0 ∧ manifests = args := by
  unfold remote_deployment.argument_layout.ArgumentLayout.of
  by_cases hm : manifests = args <;> by_cases hz : serializer_ids = 0#usize <;>
    by_cases hs : serializer_ids = args <;> by_cases hf : has_manifest = args <;>
    simp_all

/- Informal: every other combination of lengths is refused (`DaemonMsgCreateSerializer.scala:237-244`). -/
theorem argument_layout_uneven_iff (args manifests serializer_ids has_manifest : Usize) :
    remote_deployment.argument_layout.ArgumentLayout.of
      args manifests serializer_ids has_manifest = ok .Uneven ↔
      manifests ≠ args ∨
        (serializer_ids.val > 0 ∧ (serializer_ids ≠ args ∨ has_manifest ≠ args)) := by
  unfold remote_deployment.argument_layout.ArgumentLayout.of
  by_cases hm : manifests = args <;> by_cases hz : serializer_ids = 0#usize <;>
    by_cases hs : serializer_ids = args <;> by_cases hf : has_manifest = args <;>
    simp_all <;> scalar_tac

-- ============================================================================
-- Received failures (`remote_throwable_contract.qnt`, #2933; `remote_serializer_fallback_contract.qnt`, #3627)
-- ============================================================================

/- Informal: a failure is made from its text alone exactly when it arrived without a cause and its class,
which has a serializer of its own, takes a text (`ThrowableSupport.scala:80-81,99-101`). -/
theorem throwable_verdict_rebuilt_iff (named : throwable.received_class.ReceivedClass)
    (cause : throwable.received_cause.ReceivedCause) :
    throwable.throwable_verdict.ThrowableVerdict.of named cause = ok .Rebuilt ↔
      cause = .Absent ∧ ∃ takes_cause, named = .Bound true takes_cause := by
  rcases named with _ | _ | _ | ⟨takes_text, takes_cause⟩
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · cases takes_text <;> cases takes_cause <;> cases cause <;>
      simp [throwable.throwable_verdict.ThrowableVerdict.of]

/- Informal: a failure is made from its text and its cause exactly when the cause is a failure and the
class, which has a serializer of its own, takes both (`ThrowableSupport.scala:80-81,91-97`). -/
theorem throwable_verdict_rebuilt_with_cause_iff (named : throwable.received_class.ReceivedClass)
    (cause : throwable.received_cause.ReceivedCause) :
    throwable.throwable_verdict.ThrowableVerdict.of named cause = ok .RebuiltWithCause ↔
      cause = .Failure ∧ ∃ takes_text, named = .Bound takes_text true := by
  rcases named with _ | _ | _ | ⟨takes_text, takes_cause⟩
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · cases takes_text <;> cases takes_cause <;> cases cause <;>
      simp [throwable.throwable_verdict.ThrowableVerdict.of]

/- Informal: the replacement loses the name of the class exactly when the class is known and only the
disabled Java serializer takes it, whatever the cause is (`ThrowableSupport.scala:80-88`). -/
theorem throwable_verdict_replaced_under_no_name_iff (named : throwable.received_class.ReceivedClass)
    (cause : throwable.received_cause.ReceivedCause) :
    throwable.throwable_verdict.ThrowableVerdict.of named cause = ok .ReplacedUnderNoName ↔
      named = .JavaDisabled := by
  rcases named with _ | _ | _ | ⟨takes_text, takes_cause⟩
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · cases takes_text <;> cases takes_cause <;> cases cause <;>
      simp [throwable.throwable_verdict.ThrowableVerdict.of]

/- Informal: the replacement keeps the name of the class exactly when no class has the name, no serializer is
bound to the class, or the class has a serializer and the failure cannot be made: its cause is unreadable, or
the constructor that this cause needs is missing (`ThrowableSupport.scala:76-79,91-110`). -/
theorem throwable_verdict_replaced_under_its_name_iff (named : throwable.received_class.ReceivedClass)
    (cause : throwable.received_cause.ReceivedCause) :
    throwable.throwable_verdict.ThrowableVerdict.of named cause = ok .ReplacedUnderItsName ↔
      named = .Unknown ∨ named = .Unbound ∨ ∃ takes_text takes_cause, named = .Bound takes_text takes_cause ∧
        (cause = .Unreadable ∨ (cause = .Absent ∧ takes_text = false) ∨
          (cause = .Failure ∧ takes_cause = false)) := by
  rcases named with _ | _ | _ | ⟨takes_text, takes_cause⟩
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · simp [throwable.throwable_verdict.ThrowableVerdict.of]
  · cases takes_text <;> cases takes_cause <;> cases cause <;>
      simp [throwable.throwable_verdict.ThrowableVerdict.of]

/- Informal: an outbound stream stays down exactly when the transport has shut down or the association was
removed, when the transport pulled its kill switch, or when the materializer was stopped
(`Association.scala:991-996,1002-1025`). -/
theorem outbound_stream_end_restart_never_iff (ended : outbound_stream.outbound_stream_end.OutboundStreamEnd)
    (is_closed : Bool) :
    outbound_stream.outbound_stream_end.OutboundStreamEnd.restart ended is_closed = ok .Never ↔
      is_closed = true ∨ ended = .TransportShutdown ∨ ended = .Terminated := by
  cases ended <;> cases is_closed <;>
    simp [outbound_stream.outbound_stream_end.OutboundStreamEnd.restart]

/- Informal: the restart counter decides exactly about an open association whose stream failed without a
stop for idleness or quarantine (`Association.scala:1029-1038,1064-1080`). -/
theorem outbound_stream_end_restart_counted_iff (ended : outbound_stream.outbound_stream_end.OutboundStreamEnd)
    (is_closed : Bool) :
    outbound_stream.outbound_stream_end.OutboundStreamEnd.restart ended is_closed = ok .Counted ↔
      is_closed = false ∧ ended = .Failed := by
  cases ended <;> cases is_closed <;>
    simp [outbound_stream.outbound_stream_end.OutboundStreamEnd.restart]

/- Informal: the next message starts the stream again without a look at the counter exactly when the
association is open and the stream completed or was stopped for idleness or quarantine
(`Association.scala:997-1000,1055-1063`). -/
theorem outbound_stream_end_restart_lazy_iff (ended : outbound_stream.outbound_stream_end.OutboundStreamEnd)
    (is_closed : Bool) :
    outbound_stream.outbound_stream_end.OutboundStreamEnd.restart ended is_closed = ok .Lazy ↔
      is_closed = false ∧ (ended = .Completed ∨ ended = .StoppedIdle ∨ ended = .StoppedQuarantined) := by
  cases ended <;> cases is_closed <;>
    simp [outbound_stream.outbound_stream_end.OutboundStreamEnd.restart]

/- Informal: the end of a stream quarantines the peer exactly when it is the control stream of an open
association, and it failed or was stopped for idleness (`Association.scala:1007,1040-1048`). -/
theorem outbound_stream_end_quarantines_iff (ended : outbound_stream.outbound_stream_end.OutboundStreamEnd)
    (is_control is_closed : Bool) :
    outbound_stream.outbound_stream_end.OutboundStreamEnd.quarantines ended is_control is_closed = ok true ↔
      is_control = true ∧ is_closed = false ∧ (ended = .StoppedIdle ∨ ended = .Failed) := by
  cases ended <;> cases is_control <;> cases is_closed <;>
    simp [outbound_stream.outbound_stream_end.OutboundStreamEnd.quarantines]

/- Informal: an association is idle for the time from its last use to now, and for no time when another
thread has used it after the clock was read. The state of the UID stays the same, and no input fails
(`Association.scala:693-694`). -/
theorem idle_association_at (now_nanos last_used_nanos : Std.U64) (uid_state : association_state.remote_uid_state.RemoteUidState) :
    outbound_stream.idle_association.IdleAssociation.at now_nanos last_used_nanos uid_state ⦃ idle =>
      idle.idle_nanos.val = now_nanos.val - last_used_nanos.val ∧ idle.uid_state = uid_state ⦄ := by
  have hDifference : (core.num.U64.saturating_sub now_nanos last_used_nanos).val =
      now_nanos.val - last_used_nanos.val := by
    simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
    have hMax : Max.max 0 (now_nanos.bv.toNat - last_used_nanos.bv.toNat) =
        now_nanos.bv.toNat - last_used_nanos.bv.toNat := Nat.max_eq_right (Nat.zero_le _)
    rw [hMax]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  simp [outbound_stream.idle_association.IdleAssociation.at, lift, hDifference]

/- Informal: a tick of the idle timer quarantines the peer exactly when nobody has used the association for
`quarantine-idle-outbound-after` and the peer is not quarantined already (`Association.scala:695`). -/
theorem idle_association_on_tick_quarantine_iff (idle : outbound_stream.idle_association.IdleAssociation)
    (stop_after quarantine_after : Std.U64) :
    outbound_stream.idle_association.IdleAssociation.on_tick idle stop_after quarantine_after = ok .Quarantine ↔
      quarantine_after.val ≤ idle.idle_nanos.val ∧ idle.uid_state ≠ .UidQuarantined := by
  rcases idle with ⟨nanos, uid⟩
  cases uid <;> simp [outbound_stream.idle_association.IdleAssociation.on_tick] <;> split_ifs <;> simp

/- Informal: a tick stops the idle streams exactly when nobody has used the association for
`stop-idle-outbound-after`, and it does not quarantine the peer (`Association.scala:709`). -/
theorem idle_association_on_tick_stop_iff (idle : outbound_stream.idle_association.IdleAssociation)
    (stop_after quarantine_after : Std.U64) :
    outbound_stream.idle_association.IdleAssociation.on_tick idle stop_after quarantine_after = ok .StopStreams ↔
      stop_after.val ≤ idle.idle_nanos.val ∧
        (idle.idle_nanos.val < quarantine_after.val ∨ idle.uid_state = .UidQuarantined) := by
  rcases idle with ⟨nanos, uid⟩
  cases uid <;> simp [outbound_stream.idle_association.IdleAssociation.on_tick] <;> split_ifs <;> simp <;> scalar_tac

/- Informal: a tick of the idle timer never fails (`Association.scala:695-745`). -/
theorem idle_association_on_tick_total (idle : outbound_stream.idle_association.IdleAssociation)
    (stop_after quarantine_after : Std.U64) :
    ∃ action, outbound_stream.idle_association.IdleAssociation.on_tick idle stop_after quarantine_after = ok action := by
  rcases idle with ⟨nanos, uid⟩
  cases uid <;> simp [outbound_stream.idle_association.IdleAssociation.on_tick] <;> split_ifs <;> simp

/- Informal: the tick itself stops the streams of a peer that it could not quarantine, exactly when the peer
has no UID and nobody has used the association in the meantime (`Association.scala:704-708`). -/
theorem idle_association_stops_without_uid_iff (idle : outbound_stream.idle_association.IdleAssociation) (quarantine_after : Std.U64) :
    outbound_stream.idle_association.IdleAssociation.stops_without_uid idle quarantine_after = ok true ↔
      idle.uid_state = .UidUnknown ∧ quarantine_after.val ≤ idle.idle_nanos.val := by
  rcases idle with ⟨nanos, uid⟩
  cases uid <;> simp [outbound_stream.idle_association.IdleAssociation.stops_without_uid]

/- Informal: the transport removes an association exactly when nobody has used it for
`remove-quarantined-association-after`, and its peer is quarantined or has no UID
(`Association.scala:1222-1226`). -/
theorem idle_association_is_removable_iff (idle : outbound_stream.idle_association.IdleAssociation) (remove_after : Std.U64) :
    outbound_stream.idle_association.IdleAssociation.is_removable idle remove_after = ok true ↔
      remove_after.val ≤ idle.idle_nanos.val ∧
        (idle.uid_state = .UidQuarantined ∨ idle.uid_state = .UidUnknown) := by
  rcases idle with ⟨nanos, uid⟩
  cases uid <;> simp [outbound_stream.idle_association.IdleAssociation.is_removable]

end RemoteDomain.Proofs
