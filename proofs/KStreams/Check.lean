import KStreams.Example
import KStreams.Protobuf
import KStreams.Time
import KStreams.TaskTime
import KStreams.Ticks
import KStreams.Drain
import KStreams.WaitOnMiss
import KStreams.Join
import KStreams.TableJoin
import KStreams.Windows
import KStreams.Merge
import KStreams.Later
import KStreams.Dedupe
import KStreams.Groups
import KStreams.ConsumerGroup
import KStreams.ConsumerTimers
import KStreams.Poll
import KStreams.Early
import KStreams.Memory
import KStreams.Wal
import KStreams.Lease
import KStreams.KafkaVersions
import KStreams.ClassicGroupParity
import KStreams.CoordinatorBatchParity
import KStreams.KafkaTxnVerification
import KStreams.RedpandaGroupTxn
import KStreams.RedpandaGroupWire
import KStreams.RedpandaTxnParity
import KStreams.ProducerLanes
import KStreams.OffsetLookup
import KStreams.ConnectionClose
import KStreams.ReplayDrain
import KStreams.SimWait
import KStreams.AtLeastOnce
import KStreams.LooseSink
import KStreams.Keys
import KStreams.Aborted
import KStreams.Events
import KStreams.Stores
import KStreams.Overlap
import KStreams.Scheduler
import KStreams.Repartition
import KStreams.Sink
import KStreams.Outbox
import KStreams.SharedSink
import KStreams.Parking
import KStreams.Ownership
import KStreams.Assignment
import KStreams.Resend
import KStreams.ProducerShutdown
import KStreams.ProducerOrder

/-!
Fails to build if one of the main theorems depends on anything but the axioms of Lean itself. An unfinished
proof would show up here as `sorryAx`.
-/

namespace KStreams

/-- info: 'KStreams.Assignment.exact_coverage' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Assignment.exact_coverage
/-- info: 'KStreams.Assignment.reuse' depends on axioms: [propext] -/
#guard_msgs in #print axioms Assignment.reuse
/-- info: 'KStreams.Assignment.weighted_step' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Assignment.weighted_step

/-- info: 'KStreams.Drain.empty_prefix' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Drain.empty_prefix
/-- info: 'KStreams.Drain.buffered_key_alone_is_not_enough' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Drain.buffered_key_alone_is_not_enough

/-- info: 'KStreams.Ticks.exactly_once' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ticks.exactly_once
/-- info: 'KStreams.Ticks.time_only' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ticks.time_only
/-- info: 'KStreams.Ticks.one_call_each' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ticks.one_call_each

/-- info: 'KStreams.exactly_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms exactly_once
/-- info: 'KStreams.checkpoint_output_is_fixed' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms checkpoint_output_is_fixed
/-- info: 'KStreams.cancel_before_checkpoint' depends on axioms: [propext] -/
#guard_msgs in #print axioms cancel_before_checkpoint
/-- info: 'KStreams.takeover' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms takeover
/-- info: 'KStreams.reader' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms reader
/-- info: 'KStreams.evicted_entries_come_back' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms evicted_entries_come_back
/-- info: 'KStreams.way_forward' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms way_forward
/-- info: 'KStreams.other_order_loses_state' does not depend on any axioms -/
#guard_msgs in #print axioms other_order_loses_state
/-- info: 'KStreams.channel_content' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms channel_content
/-- info: 'KStreams.channel_order' depends on axioms: [propext] -/
#guard_msgs in #print axioms channel_order
/-- info: 'KStreams.can_drain' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms can_drain
/-- info: 'KStreams.drained_content' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms drained_content
/-- info: 'KStreams.totals_correct' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms totals_correct
/-- info: 'KStreams.key_has_one_partition' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms key_has_one_partition
/-- info: 'KStreams.output_is_changelog' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms output_is_changelog
/-- info: 'KStreams.results_correct' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms results_correct
/-- info: 'KStreams.Example.app_correct' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Example.app_correct
/-- info: 'KStreams.Example.app_can_finish' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Example.app_can_finish
/-- info: 'KStreams.Time.not_late_because_of_others' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.not_late_because_of_others
/-- info: 'KStreams.Time.other_order_makes_records_late' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.other_order_makes_records_late
/-- info: 'KStreams.Time.time_moves_on' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.time_moves_on
/-- info: 'KStreams.Time.not_late_because_of_quiet' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.not_late_because_of_quiet
/-- info: 'KStreams.Time.own_clock_makes_records_late' depends on axioms: [propext] -/
#guard_msgs in #print axioms Time.own_clock_makes_records_late
/-- info: 'KStreams.Time.outside_source' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.outside_source
/-- info: 'KStreams.Time.written_source' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.written_source
/-- info: 'KStreams.Time.committed_time' depends on axioms: [propext] -/
#guard_msgs in #print axioms Time.committed_time
/-- info: 'KStreams.Time.quiet_chain' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Time.quiet_chain
/-- info: 'KStreams.Time.quiet_offer' depends on axioms: [propext] -/
#guard_msgs in #print axioms Time.quiet_offer
/-- info: 'KStreams.WaitOnMiss.first_match' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms WaitOnMiss.first_match
/-- info: 'KStreams.WaitOnMiss.release_prefix' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms WaitOnMiss.release_prefix
/-- info: 'KStreams.WaitOnMiss.no_starvation' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms WaitOnMiss.no_starvation
/-- info: 'KStreams.WaitOnMiss.checkpoint' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms WaitOnMiss.checkpoint
/-- info: 'KStreams.WaitOnMiss.only_misses_wait' depends on axioms: [propext] -/
#guard_msgs in #print axioms WaitOnMiss.only_misses_wait
/-- info: 'KStreams.WaitOnMiss.rereading_loses_match' depends on axioms: [propext] -/
#guard_msgs in #print axioms WaitOnMiss.rereading_loses_match
/-- info: 'KStreams.WaitOnMiss.split_commit_duplicates' depends on axioms: [propext] -/
#guard_msgs in #print axioms WaitOnMiss.split_commit_duplicates
/-- info: 'KStreams.Ticks.wake_after_write' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Ticks.wake_after_write
/-- info: 'KStreams.Ticks.startup_probe' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Ticks.startup_probe
/-- info: 'KStreams.Ticks.retry_portion' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Ticks.retry_portion
/-- info: 'KStreams.Ticks.separate_probes' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Ticks.separate_probes
/-- info: 'KStreams.Join.complete' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Join.complete
/-- info: 'KStreams.Join.mem_pairs' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Join.mem_pairs
/-- info: 'KStreams.Join.other_lateness_loses_pairs' depends on axioms: [propext] -/
#guard_msgs in #print axioms Join.other_lateness_loses_pairs
/-- info: 'KStreams.owner_state' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms owner_state
/-- info: 'KStreams.output_correct' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms output_correct
/-- info: 'KStreams.total_of_other_partition' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms total_of_other_partition
/-- info: 'KStreams.Events.exactly_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Events.exactly_once
/-- info: 'KStreams.Events.takeover' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Events.takeover
/-- info: 'KStreams.Events.way_forward' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Events.way_forward
/-- info: 'KStreams.Events.exactly_once_sources' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Events.exactly_once_sources
/-- info: 'KStreams.Events.any_source_can_go_on' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Events.any_source_can_go_on
/-- info: 'KStreams.Stores.own_data' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Stores.own_data
/-- info: 'KStreams.Stores.starts_empty' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Stores.starts_empty
/-- info: 'KStreams.Stores.complete_since_added' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Stores.complete_since_added
/-- info: 'KStreams.Stores.global_ids_mix_up_stores' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Stores.global_ids_mix_up_stores
/-- info: 'KStreams.Stores.nothing_lost' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Stores.nothing_lost
/-- info: 'KStreams.Overlap.overlap_correct' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Overlap.overlap_correct
/-- info: 'KStreams.Overlap.never_stuck' does not depend on any axioms -/
#guard_msgs in #print axioms Overlap.never_stuck
/-- info: 'KStreams.Scheduler.one_place' depends on axioms: [propext] -/
#guard_msgs in #print axioms Scheduler.one_place
/-- info: 'KStreams.Scheduler.wake_counted' depends on axioms: [propext] -/
#guard_msgs in #print axioms Scheduler.wake_counted
/-- info: 'KStreams.Scheduler.shutdown_is_final' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Scheduler.shutdown_is_final
/-- info: 'KStreams.Scheduler.finite_wait' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Scheduler.finite_wait
/-- info: 'KStreams.Repartition.exactly_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Repartition.exactly_once
/-- info: 'KStreams.Repartition.one_task_per_key' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Repartition.one_task_per_key
/-- info: 'KStreams.Repartition.cancelled_changes_nothing' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Repartition.cancelled_changes_nothing
/-- info: 'KStreams.Repartition.way_forward' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Repartition.way_forward
/-- info: 'KStreams.Repartition.other_order_loses_records' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Repartition.other_order_loses_records
/-- info: 'KStreams.Repartition.copy_in_advance' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Repartition.copy_in_advance
/-- info: 'KStreams.Sink.exactly_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Sink.exactly_once
/-- info: 'KStreams.Sink.way_forward' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Sink.way_forward
/-- info: 'KStreams.Sink.careless_writes_twice' does not depend on any axioms -/
#guard_msgs in #print axioms Sink.careless_writes_twice
/-- info: 'KStreams.Parking.in_order' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Parking.in_order
/-- info: 'KStreams.Parking.nobody_waits_for_others' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Parking.nobody_waits_for_others
/-- info: 'KStreams.Parking.careless_changes_the_order' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Parking.careless_changes_the_order
/-- info: 'KStreams.Ownership.fight_ends' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Ownership.fight_ends
/-- info: 'KStreams.Ownership.right_one_wins' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Ownership.right_one_wins
/-- info: 'KStreams.Ownership.never_abandoned' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ownership.never_abandoned
/-- info: 'KStreams.Ownership.stubborn_ones_fight_forever' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ownership.stubborn_ones_fight_forever
/-- info: 'KStreams.SharedSink.each_task_alone' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms SharedSink.each_task_alone
/-- info: 'KStreams.SharedSink.exactly_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms SharedSink.exactly_once
/-- info: 'KStreams.SharedSink.careless_writes_twice' depends on axioms: [propext] -/
#guard_msgs in #print axioms SharedSink.careless_writes_twice
/-- info: 'KStreams.SharedSink.right_index' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms SharedSink.right_index
/-- info: 'KStreams.SharedSink.index_follows' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms SharedSink.index_follows
/-- info: 'KStreams.SharedSink.hasty_loses_the_index' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms SharedSink.hasty_loses_the_index
/-- info: 'KStreams.SharedSink.one_row_per_key' depends on axioms: [propext] -/
#guard_msgs in #print axioms SharedSink.one_row_per_key
/-- info: 'KStreams.SharedSink.newest_values' depends on axioms: [propext] -/
#guard_msgs in #print axioms SharedSink.newest_values
/-- info: 'KStreams.SharedSink.index_from_rows' depends on axioms: [propext] -/
#guard_msgs in #print axioms SharedSink.index_from_rows
/-- info: 'KStreams.SharedSink.same_base' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms SharedSink.same_base
/-- info: 'KStreams.Outbox.sends_what_is_committed' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Outbox.sends_what_is_committed
/-- info: 'KStreams.Outbox.unchecked_sends_what_has_failed' does not depend on any axioms -/
#guard_msgs in #print axioms Outbox.unchecked_sends_what_has_failed
/-- info: 'KStreams.Windows.closed_once' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.closed_once
/-- info: 'KStreams.Windows.table_is_complete' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.table_is_complete
/-- info: 'KStreams.Windows.not_deleted_early' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Windows.not_deleted_early
/-- info: 'KStreams.Windows.rounds_do_not_matter' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.rounds_do_not_matter
/-- info: 'KStreams.Windows.careless_depends_on_rounds' depends on axioms: [propext] -/
#guard_msgs in #print axioms Windows.careless_depends_on_rounds
/-- info: 'KStreams.Windows.Gate.results_are_never_late' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.Gate.results_are_never_late
/-- info: 'KStreams.Windows.Session.together' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.Session.together
/-- info: 'KStreams.Windows.Session.any_order' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.Session.any_order
/-- info: 'KStreams.Windows.Session.bounds_are_enough' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.Session.bounds_are_enough
/-- info: 'KStreams.Windows.Session.in_one_result' depends on axioms: [propext] -/
#guard_msgs in #print axioms Windows.Session.in_one_result
/-- info: 'KStreams.Windows.any_split' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Windows.any_split
/-- info: 'KStreams.Merge.in_order' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Merge.in_order
/-- info: 'KStreams.Merge.each_source_in_its_order' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Merge.each_source_in_its_order
/-- info: 'KStreams.Merge.can_go_on' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Merge.can_go_on
/-- info: 'KStreams.Merge.nobody_waits_forever' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Merge.nobody_waits_forever
/-- info: 'KStreams.Join.alone_once' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Join.alone_once
/-- info: 'KStreams.TableJoin.shows_both_sides' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms TableJoin.shows_both_sides
/-- info: 'KStreams.Later.nothing_stays_outdated' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Later.nothing_stays_outdated
/-- info: 'KStreams.LooseSink.at_least_once' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms LooseSink.at_least_once
/-- info: 'KStreams.LooseSink.same_id_same_item' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms LooseSink.same_id_same_item
/-- info: 'KStreams.LooseSink.last_value_wins' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms LooseSink.last_value_wins
/-- info: 'KStreams.Keys.strings' does not depend on any axioms -/
#guard_msgs in #print axioms Keys.strings
/-- info: 'KStreams.Keys.signed_numbers' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Keys.signed_numbers
/-- info: 'KStreams.Keys.pairs' depends on axioms: [propext] -/
#guard_msgs in #print axioms Keys.pairs
/-- info: 'KStreams.Keys.same_order' depends on axioms: [propext] -/
#guard_msgs in #print axioms Keys.same_order
/-- info: 'KStreams.Keys.different' does not depend on any axioms -/
#guard_msgs in #print axioms Keys.different
/-- info: 'KStreams.Aborted.exactly_the_committed' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Aborted.exactly_the_committed
/-- info: 'KStreams.Dedupe.forgetting_changes_nothing' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Dedupe.forgetting_changes_nothing
/-- info: 'KStreams.Dedupe.far_apart' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Dedupe.far_apart
/-- info: 'KStreams.Groups.group_is_its_members' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Groups.group_is_its_members
/-- info: 'KStreams.Groups.skipping_is_wrong' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Groups.skipping_is_wrong
/-- info: 'KStreams.Early.markers_tell_everything' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Early.markers_tell_everything
/-- info: 'KStreams.Early.without_fencing_it_stays_wrong' does not depend on any axioms -/
#guard_msgs in #print axioms Early.without_fencing_it_stays_wrong
/-- info: 'KStreams.Early.last_value_is_right' depends on axioms: [propext] -/
#guard_msgs in #print axioms Early.last_value_is_right
/-- info: 'KStreams.Early.without_repair_it_stays_wrong' depends on axioms: [propext] -/
#guard_msgs in #print axioms Early.without_repair_it_stays_wrong
/-- info: 'KStreams.Resend.in_order' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.in_order
/-- info: 'KStreams.Resend.complete' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.complete
/-- info: 'KStreams.Resend.late_copies_do_nothing' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.late_copies_do_nothing
/-- info: 'KStreams.Resend.recognized' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.recognized
/-- info: 'KStreams.Resend.way_forward' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.way_forward
/-- info: 'KStreams.ProducerShutdown.a_sealed_scan_cannot_miss_a_publication' depends on axioms: [propext] -/
#guard_msgs in #print axioms ProducerShutdown.a_sealed_scan_cannot_miss_a_publication
/-- info: 'KStreams.ProducerShutdown.final_end_needs_every_sender' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms ProducerShutdown.final_end_needs_every_sender
/-- info: 'KStreams.ProducerOrder.known_copies_do_not_change_first_appearances' depends on axioms: [propext] -/
#guard_msgs in #print axioms ProducerOrder.known_copies_do_not_change_first_appearances
/-- info: 'KStreams.ProducerOrder.unreported_copies_do_not_change_reported_order' depends on axioms: [propext] -/
#guard_msgs in #print axioms ProducerOrder.unreported_copies_do_not_change_reported_order
/-- info: 'KStreams.Resend.a_new_producer_cannot_start_with_a_gap' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.a_new_producer_cannot_start_with_a_gap
/-- info: 'KStreams.Resend.gate_keeps_one_before_the_first_ack' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.gate_keeps_one_before_the_first_ack
/-- info: 'KStreams.Resend.six_are_too_many' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.six_are_too_many
/-- info: 'KStreams.Resend.refused_retry_does_not_reuse_numbers' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Resend.refused_retry_does_not_reuse_numbers
/-- info: 'KStreams.Resend.Late.accepted_is_right' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.Late.accepted_is_right
/-- info: 'KStreams.Resend.Late.failed_renewal_stops_the_next_transaction' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.Late.failed_renewal_stops_the_next_transaction
/-- info: 'KStreams.Resend.Late.same_epoch_is_wrong' depends on axioms: [propext] -/
#guard_msgs in #print axioms Resend.Late.same_epoch_is_wrong
/-- info: 'KStreams.Resend.no_late_retry' depends on axioms: [propext] -/
#guard_msgs in #print axioms Resend.no_late_retry
/-- info: 'KStreams.Resend.seal_requires_acknowledgements' does not depend on any axioms -/
#guard_msgs in #print axioms Resend.seal_requires_acknowledgements
/-- info: 'KStreams.Resend.sealed_cannot_write' does not depend on any axioms -/
#guard_msgs in #print axioms Resend.sealed_cannot_write

/-- info: 'KStreams.Early.gone_is_right' does not depend on any axioms -/
#guard_msgs in #print axioms Early.gone_is_right
/-- info: 'KStreams.Early.gone_has_its_value' depends on axioms: [propext] -/
#guard_msgs in #print axioms Early.gone_has_its_value
/-- info: 'KStreams.Memory.dropping_changes_nothing' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Memory.dropping_changes_nothing

/-- info: 'KStreams.Memory.reclaiming_deletions' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Memory.reclaiming_deletions
/-- info: 'KStreams.Memory.growing_is_safe' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.growing_is_safe
/-- info: 'KStreams.Memory.arrives' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.arrives
/-- info: 'KStreams.Memory.small_batches_share_a_turn' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.small_batches_share_a_turn
/-- info: 'KStreams.Memory.something_can_be_done' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.something_can_be_done
/-- info: 'KStreams.Memory.everything_is_processed' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.everything_is_processed
/-- info: 'KStreams.Memory.waiting_for_memory_is_forever' depends on axioms: [propext] -/
#guard_msgs in #print axioms Memory.waiting_for_memory_is_forever
/-- info: 'KStreams.Wal.takeover' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Wal.takeover
/-- info: 'KStreams.Wal.tables_are_committed' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Wal.tables_are_committed
/-- info: 'KStreams.Wal.works_with_the_right_state' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Wal.works_with_the_right_state
/-- info: 'KStreams.Wal.commits_stay' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Wal.commits_stay
/-- info: 'KStreams.Wal.way_forward' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Wal.way_forward
/-- info: 'KStreams.Wal.forgetting_early_loses_state' does not depend on any axioms -/
#guard_msgs in #print axioms Wal.forgetting_early_loses_state
/-- info: 'KStreams.Wal.deleting_what_is_named_loses_state' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Wal.deleting_what_is_named_loses_state
/-- info: 'KStreams.Wal.reader' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Wal.reader
/-- info: 'KStreams.Wal.tables_first_has_a_gap' does not depend on any axioms -/
#guard_msgs in #print axioms Wal.tables_first_has_a_gap
/-- info: 'KStreams.AtLeastOnce.nothing_lost' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms AtLeastOnce.nothing_lost
/-- info: 'KStreams.AtLeastOnce.last_value_is_right' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms AtLeastOnce.last_value_is_right
/-- info: 'KStreams.AtLeastOnce.same_records' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms AtLeastOnce.same_records
/-- info: 'KStreams.AtLeastOnce.can_finish' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms AtLeastOnce.can_finish
/-- info: 'KStreams.AtLeastOnce.totals_can_be_too_high' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms AtLeastOnce.totals_can_be_too_high
/-- info: 'KStreams.AtLeastOnce.too_early_commit_loses' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms AtLeastOnce.too_early_commit_loses
/-- info: 'KStreams.Lease.one_at_a_time' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Lease.one_at_a_time
/-- info: 'KStreams.Lease.in_blocks' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Lease.in_blocks
/-- info: 'KStreams.Lease.can_begin' depends on axioms: [propext] -/
#guard_msgs in #print axioms Lease.can_begin
/-- info: 'KStreams.Lease.bounded_wait' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Lease.bounded_wait
/-- info: 'KStreams.Lease.bounded_append' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Lease.bounded_append
/-- info: 'KStreams.Lease.no_late_value' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Lease.no_late_value
/-- info: 'KStreams.Lease.impatient_ones_overlap' does not depend on any axioms -/
#guard_msgs in #print axioms Lease.impatient_ones_overlap
/-- info: 'KStreams.Lease.stopping_before_the_begin_says_nothing' does not depend on any axioms -/
#guard_msgs in #print axioms Lease.stopping_before_the_begin_says_nothing

/-- info: 'KStreams.ConnectionClose.close_clears_pending' does not depend on any axioms -/
#guard_msgs in #print axioms ConnectionClose.close_clears_pending
/-- info: 'KStreams.ConnectionClose.closing_wins_writer_race' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConnectionClose.closing_wins_writer_race
/-- info: 'KStreams.ConnectionClose.reply_keeps_socket' does not depend on any axioms -/
#guard_msgs in #print axioms ConnectionClose.reply_keeps_socket
/-- info: 'KStreams.ConnectionClose.no_owner_closes_socket' does not depend on any axioms -/
#guard_msgs in #print axioms ConnectionClose.no_owner_closes_socket

/-- info: 'KStreams.OffsetLookup.terminal_does_not_wait' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.terminal_does_not_wait

/-- info: 'KStreams.OffsetLookup.other_reset_does_not_block' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.other_reset_does_not_block
/-- info: 'KStreams.OffsetLookup.seek_wins' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.seek_wins
/-- info: 'KStreams.OffsetLookup.first_attempt_needs_no_backoff' does not depend on any axioms -/
#guard_msgs in #print axioms OffsetLookup.first_attempt_needs_no_backoff
/-- info: 'KStreams.OffsetLookup.missing_leader_backs_off' does not depend on any axioms -/
#guard_msgs in #print axioms OffsetLookup.missing_leader_backs_off

/-- info: 'KStreams.OffsetLookup.other_groups_cannot_supply_offsets' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms OffsetLookup.other_groups_cannot_supply_offsets
/-- info: 'KStreams.OffsetLookup.duplicate_groups_are_ambiguous' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.duplicate_groups_are_ambiguous
/-- info: 'KStreams.OffsetLookup.timeout_depends_on_request' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.timeout_depends_on_request
/-- info: 'KStreams.OffsetLookup.one_attempt_per_reply' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.one_attempt_per_reply
/-- info: 'KStreams.OffsetLookup.shared_only_for_same_set' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.shared_only_for_same_set
/-- info: 'KStreams.OffsetLookup.retry_keeps_one_owner' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.retry_keeps_one_owner
/-- info: 'KStreams.OffsetLookup.sync_waits_for_async' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.sync_waits_for_async
/-- info: 'KStreams.OffsetLookup.async_error_is_separate' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.async_error_is_separate
/-- info: 'KStreams.OffsetLookup.one_commit_deadline' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.one_commit_deadline
/-- info: 'KStreams.OffsetLookup.v1_preserves_group_error' depends on axioms: [propext] -/
#guard_msgs in #print axioms OffsetLookup.v1_preserves_group_error

/-- info: 'KStreams.ReplayDrain.completion_requires_an_acknowledged_replay' depends on axioms: [propext] -/
#guard_msgs in #print axioms ReplayDrain.completion_requires_an_acknowledged_replay
/-- info: 'KStreams.ReplayDrain.retry_keeps_debt' depends on axioms: [propext] -/
#guard_msgs in #print axioms ReplayDrain.retry_keeps_debt

/-- info: 'KStreams.ProducerLanes.shared_release_keeps_connection' does not depend on any axioms -/
#guard_msgs in #print axioms ProducerLanes.shared_release_keeps_connection
/-- info: 'KStreams.ProducerLanes.last_release_closes_connection' does not depend on any axioms -/
#guard_msgs in #print axioms ProducerLanes.last_release_closes_connection
/-- info: 'KStreams.ProducerLanes.released_dial_cannot_install' does not depend on any axioms -/
#guard_msgs in #print axioms ProducerLanes.released_dial_cannot_install

/-- info: 'KStreams.KafkaVersions.unsupported_never_dispatches' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.unsupported_never_dispatches

/-- info: 'KStreams.KafkaVersions.invalid_software_no_features' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.invalid_software_no_features

/-- info: 'KStreams.KafkaVersions.v3_hides_zero_minimum' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.v3_hides_zero_minimum
/-- info: 'KStreams.KafkaVersions.departed_broker_routes' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.departed_broker_routes

/-- info: 'KStreams.KafkaVersions.partition_retry_budget' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.partition_retry_budget

/-- info: 'KStreams.KafkaVersions.listed_retry_keeps_broker' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.listed_retry_keeps_broker

/-- info: 'KStreams.KafkaVersions.listed_offset_fields' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.listed_offset_fields

/-- info: 'KStreams.KafkaVersions.volume_bytes_present' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.volume_bytes_present

/-- info: 'KStreams.KafkaVersions.cordon_visible' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.cordon_visible

/-- info: 'KStreams.KafkaVersions.reassignment_success_count' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.reassignment_success_count

/-- info: 'KStreams.KafkaVersions.quota_time_remaining' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.quota_time_remaining

/-- info: 'KStreams.KafkaVersions.unregister_first_final' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.unregister_first_final

/-- info: 'KStreams.KafkaVersions.unregister_bounded_final' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.unregister_bounded_final

/-- info: 'KStreams.KafkaVersions.unregister_retry_limit' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.unregister_retry_limit

/-- info: 'KStreams.KafkaVersions.feature_target_stays_fixed' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.feature_target_stays_fixed

/-- info: 'KStreams.KafkaVersions.admin_feature_versions' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.admin_feature_versions

/-- info: 'KStreams.KafkaVersions.refusal_before_ready' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.refusal_before_ready

/-- info: 'KStreams.KafkaVersions.zero_refusal_disconnects' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.zero_refusal_disconnects

/-- info: 'KStreams.KafkaVersions.unencodable_retry_stays_pending' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.unencodable_retry_stays_pending

/-- info: 'KStreams.KafkaVersions.probe_preserves_throttle' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.probe_preserves_throttle
/-- info: 'KStreams.KafkaVersions.muted_never_dispatches' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.muted_never_dispatches

/-- info: 'KStreams.KafkaVersions.no_application_before_login' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.no_application_before_login
/-- info: 'KStreams.KafkaVersions.login_expires' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.login_expires
/-- info: 'KStreams.KafkaVersions.refusal_only_during_backoff' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.refusal_only_during_backoff

/-- info: 'KStreams.KafkaVersions.clean_election_keeps_log' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.clean_election_keeps_log
/-- info: 'KStreams.KafkaVersions.election_advances_epoch' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.election_advances_epoch

/-- info: 'KStreams.KafkaVersions.recreated_topic_rejects_old_id' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.recreated_topic_rejects_old_id

/-- info: 'KStreams.KafkaVersions.stale_fetch_does_not_change_session' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.stale_fetch_does_not_change_session
/-- info: 'KStreams.KafkaVersions.deleting_keeps_the_log_end' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.deleting_keeps_the_log_end

/-- info: 'KStreams.KafkaVersions.late_marker_preserves_newer_offset' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.late_marker_preserves_newer_offset
/-- info: 'KStreams.KafkaVersions.growing_partitions_keeps_the_prefix' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.growing_partitions_keeps_the_prefix

/-- info: 'KStreams.KafkaVersions.v2_changes_the_identity' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.v2_changes_the_identity
/-- info: 'KStreams.KafkaVersions.v2_retry_uses_the_same_identity' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.v2_retry_uses_the_same_identity
/-- info: 'KStreams.KafkaVersions.previous_epoch_cannot_reverse_a_decision' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.previous_epoch_cannot_reverse_a_decision
/-- info: 'KStreams.KafkaVersions.previous_epoch_waits_for_markers' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.previous_epoch_waits_for_markers
/-- info: 'KStreams.KafkaVersions.next_abort_waits_for_markers' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.next_abort_waits_for_markers

/-- info: 'KStreams.KafkaVersions.timestamp_lookup_respects_the_log_start' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.timestamp_lookup_respects_the_log_start

/-- info: 'KStreams.ConsumerGroup.no_grant_during_revocation' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.no_grant_during_revocation
/-- info: 'KStreams.ConsumerGroup.no_grant_without_explicit_ack' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.no_grant_without_explicit_ack
/-- info: 'KStreams.ConsumerGroup.static_replacement_keeps_reservation' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.static_replacement_keeps_reservation
/-- info: 'KStreams.ConsumerGroup.heartbeat_recovery_does_not_allow_stale_commit' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.heartbeat_recovery_does_not_allow_stale_commit
/-- info: 'KStreams.ConsumerGroup.no_anonymous_commit_after_loss' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.no_anonymous_commit_after_loss
/-- info: 'KStreams.ConsumerGroup.reconciliation_fences_an_old_join' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.reconciliation_fences_an_old_join
/-- info: 'KStreams.ConsumerGroup.heartbeat_keeps_origin' does not depend on any axioms -/
#guard_msgs in #print axioms ConsumerGroup.heartbeat_keeps_origin
/-- info: 'KStreams.ConsumerGroup.initial_snapshot_resolves_cached_grants' depends on axioms: [propext,
 Classical.choice,
 Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.initial_snapshot_resolves_cached_grants
/-- info: 'KStreams.ConsumerGroup.agreement_prevents_replacement' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.agreement_prevents_replacement
/-- info: 'KStreams.ConsumerGroup.switching_protocol_keeps_offsets' does not depend on any axioms -/
#guard_msgs in #print axioms ConsumerGroup.switching_protocol_keeps_offsets
/-- info: 'KStreams.ConsumerGroup.repair_keeps_assignment' does not depend on any axioms -/
#guard_msgs in #print axioms ConsumerGroup.repair_keeps_assignment
/-- info: 'KStreams.ConsumerGroup.same_echo_does_not_loop' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.same_echo_does_not_loop
/-- info: 'KStreams.ConsumerGroup.stale_topic_needs_a_new_answer' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.stale_topic_needs_a_new_answer
/-- info: 'KStreams.ConsumerGroup.the_new_answer_unblocks_assignment' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.the_new_answer_unblocks_assignment
/-- info: 'KStreams.ConsumerGroup.forgotten_partition_is_found' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.forgotten_partition_is_found
/-- info: 'KStreams.ConsumerGroup.handoff_is_left_alone' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.handoff_is_left_alone
/-- info: 'KStreams.ConsumerGroup.complete_assignment_needs_nothing' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms ConsumerGroup.complete_assignment_needs_nothing
/-- info: 'KStreams.ConsumerGroup.a_rejoin_ends_the_look' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.a_rejoin_ends_the_look
/-- info: 'KStreams.ConsumerGroup.done_stays_done' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.done_stays_done
/-- info: 'KStreams.ConsumerGroup.an_old_answer_asks_again' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.an_old_answer_asks_again
/-- info: 'KStreams.ConsumerGroup.an_old_snapshot_is_not_used' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerGroup.an_old_snapshot_is_not_used

/-- info: 'KStreams.Poll.bounded' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Poll.bounded
/-- info: 'KStreams.Poll.in_order' depends on axioms: [propext] -/
#guard_msgs in #print axioms Poll.in_order
/-- info: 'KStreams.Poll.blocked_until_seek' does not depend on any axioms -/
#guard_msgs in #print axioms Poll.blocked_until_seek
/-- info: 'KStreams.Poll.pending_cannot_advance' depends on axioms: [propext] -/
#guard_msgs in #print axioms Poll.pending_cannot_advance
/-- info: 'KStreams.Poll.report_missing_leader_once' does not depend on any axioms -/
#guard_msgs in #print axioms Poll.report_missing_leader_once

/-- info: 'KStreams.ConsumerTimers.leader_waits_until_sync' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerTimers.leader_waits_until_sync
/-- info: 'KStreams.ConsumerTimers.reset_only_waits_for_a_reply' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerTimers.reset_only_waits_for_a_reply
/-- info: 'KStreams.ConsumerTimers.heartbeat_after_reply' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms ConsumerTimers.heartbeat_after_reply
/-- info: 'KStreams.ConsumerTimers.remain_waits_for_flight' does not depend on any axioms -/
#guard_msgs in #print axioms ConsumerTimers.remain_waits_for_flight
/-- info: 'KStreams.ConsumerTimers.static_leave_epoch' does not depend on any axioms -/
#guard_msgs in #print axioms ConsumerTimers.static_leave_epoch
/-- info: 'KStreams.ConsumerTimers.heartbeat_after_failure' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerTimers.heartbeat_after_failure
/-- info: 'KStreams.ConsumerTimers.urgent_waits_only_for_flight' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerTimers.urgent_waits_only_for_flight
/-- info: 'KStreams.ConsumerTimers.overdue_after_reply' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerTimers.overdue_after_reply
/-- info: 'KStreams.ConsumerTimers.no_early_rediscovery' depends on axioms: [propext] -/
#guard_msgs in #print axioms ConsumerTimers.no_early_rediscovery
/-- info: 'KStreams.ConsumerTimers.lookup_retries_keep_request' does not depend on any axioms -/
#guard_msgs in #print axioms ConsumerTimers.lookup_retries_keep_request
/-- info: 'KStreams.ConsumerTimers.refusals_advance_time' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms ConsumerTimers.refusals_advance_time

/-- info: 'KStreams.KafkaVersions.unacknowledged_produce_never_replies' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.unacknowledged_produce_never_replies
/-- info: 'KStreams.KafkaVersions.late_write_waits_only_for_a_reply' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.late_write_waits_only_for_a_reply

/-- info: 'ClassicGroupParity.invalidTimeoutDoesNotChangeId' does not depend on any axioms -/
#guard_msgs in #print axioms ClassicGroupParity.invalidTimeoutDoesNotChangeId
/-- info: 'ClassicGroupParity.below_minimum_preserves_member' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.below_minimum_preserves_member
/-- info: 'ClassicGroupParity.v0_can_sync_until_session_deadline' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.v0_can_sync_until_session_deadline
/-- info: 'ClassicGroupParity.later_joins_use_rebalance_timeout' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.later_joins_use_rebalance_timeout

/-- info: 'ClassicGroupParity.rejected_commit_is_live_but_unlisted' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.rejected_commit_is_live_but_unlisted
/-- info: 'ClassicGroupParity.only_its_shard_can_publish' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.only_its_shard_can_publish
/-- info: 'ClassicGroupParity.deleted_group_stays_absent' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.deleted_group_stays_absent

/-- info: 'ClassicGroupParity.join_visibility_boundary' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.join_visibility_boundary
/-- info: 'ClassicGroupParity.join_does_not_extend_linger' does not depend on any axioms -/
#guard_msgs in #print axioms ClassicGroupParity.join_does_not_extend_linger
/-- info: 'ClassicGroupParity.new_join_owns_reply' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.new_join_owns_reply
/-- info: 'ClassicGroupParity.static_replacement_fences_old_join' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.static_replacement_fences_old_join
/-- info: 'ClassicGroupParity.late_join_cannot_block_close' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.late_join_cannot_block_close

/-- info: 'ClassicGroupParity.last_leave_is_empty_before_next_request' does not depend on any axioms -/
#guard_msgs in #print axioms ClassicGroupParity.last_leave_is_empty_before_next_request

/-- info: 'ClassicGroupParity.pending_announcement_delays_completion' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.pending_announcement_delays_completion

/-- info: 'ClassicGroupParity.lateLeaveKeepsReplacement' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.lateLeaveKeepsReplacement
/-- info: 'ClassicGroupParity.confirmedLeaveExcludesOldMember' depends on axioms: [propext] -/
#guard_msgs in #print axioms ClassicGroupParity.confirmedLeaveExcludesOldMember
/-- info: 'ClassicGroupParity.ungraceful_drop_does_not_confirm_leave' does not depend on any axioms -/
#guard_msgs in #print axioms ClassicGroupParity.ungraceful_drop_does_not_confirm_leave
/-- info: 'ClassicGroupParity.recover_only_at_one_end_of_a_rotation' does not depend on any axioms -/
#guard_msgs in #print axioms ClassicGroupParity.recover_only_at_one_end_of_a_rotation

/-- info: 'KafkaTxnVerification.retry_only_before_deadline' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaTxnVerification.retry_only_before_deadline

/-- info: 'KafkaTxnVerification.invalid_request_keeps_enrollment' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaTxnVerification.invalid_request_keeps_enrollment

/-- info: 'KafkaTxnVerification.accepted_stage_is_current' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaTxnVerification.accepted_stage_is_current

/-- info: 'KafkaTxnVerification.invalid_stage_keeps_enrollment' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaTxnVerification.invalid_stage_keeps_enrollment

/-- info: 'KafkaTxnVerification.fresh_after_marker_cannot_stage' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaTxnVerification.fresh_after_marker_cannot_stage

/-- info: 'KafkaTxnVerification.init_reuses_completed_fence_epoch' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaTxnVerification.init_reuses_completed_fence_epoch

/-- info: 'KafkaTxnVerification.init_without_expected_bumps_again' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaTxnVerification.init_without_expected_bumps_again

/--
info: 'KafkaTxnVerification.legacy_fence_cannot_be_retried_with_previous_epoch' depends on axioms: [propext,
 Classical.choice,
 Quot.sound]
-/
#guard_msgs in #print axioms KafkaTxnVerification.legacy_fence_cannot_be_retried_with_previous_epoch

/-- info: 'KafkaTxnVerification.guard_does_not_forget_a_lower_attempt' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaTxnVerification.guard_does_not_forget_a_lower_attempt

/-- info: 'KafkaTxnVerification.new_epoch_clears_the_old_floor' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaTxnVerification.new_epoch_clears_the_old_floor

/-- info: 'KafkaTxnVerification.v2_guard_requires_zero_on_cold_partition' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaTxnVerification.v2_guard_requires_zero_on_cold_partition

/-- info: 'KafkaTxnVerification.old_identity_recovers_rotation_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaTxnVerification.old_identity_recovers_rotation_once

/-- info: 'KStreams.KafkaVersions.validate_only_does_not_create' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.validate_only_does_not_create

/-- info: 'KStreams.KafkaVersions.rejected_append_keeps_producer_epoch' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.rejected_append_keeps_producer_epoch

/-- info: 'KStreams.KafkaVersions.sentinel_does_not_establish_a_sequence' depends on axioms: [propext,
 Classical.choice,
 Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.sentinel_does_not_establish_a_sequence

/-- info: 'KStreams.KafkaVersions.verification_precedes_ack_validation' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.verification_precedes_ack_validation

/-- info: 'KStreams.KafkaVersions.list_offsets_fits' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.list_offsets_fits
/-- info: 'KStreams.KafkaVersions.ids_for_every_topic' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.ids_for_every_topic
/-- info: 'KStreams.KafkaVersions.init_producer_newest_stable' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.init_producer_newest_stable
/-- info: 'KStreams.KafkaVersions.batch_offsets_enroll_group' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.batch_offsets_enroll_group

/-- info: 'KStreams.KafkaVersions.end_txn_preserves_mode' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.end_txn_preserves_mode

/-- info: 'KStreams.KafkaVersions.batch_produce_preserves_mode' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.batch_produce_preserves_mode

/--
info: 'KStreams.KafkaVersions.legacy_offsets_require_unknown_member' depends on axioms: [propext,
 Classical.choice,
 Quot.sound]
-/
#guard_msgs in #print axioms KafkaVersions.legacy_offsets_require_unknown_member
/-- info: 'KStreams.KafkaVersions.abort_skips_offset_retries' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.abort_skips_offset_retries
/-- info: 'KStreams.KafkaVersions.offsets_stay_in_transaction' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms KafkaVersions.offsets_stay_in_transaction

/-- info: 'CoordinatorBatchParity.deletedOffsetsCannotBePublished' depends on axioms: [propext] -/
#guard_msgs in #print axioms CoordinatorBatchParity.deletedOffsetsCannotBePublished

/-- info: 'CoordinatorBatchParity.stableFetchDoesNotRevealPending' does not depend on any axioms -/
#guard_msgs in #print axioms CoordinatorBatchParity.stableFetchDoesNotRevealPending

/-- info: 'RedpandaTxnParity.staged_implies_enrolled' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms RedpandaTxnParity.staged_implies_enrolled

/-- info: 'RedpandaTxnParity.terminal_cannot_stage' depends on axioms: [propext] -/
#guard_msgs in #print axioms RedpandaTxnParity.terminal_cannot_stage

/-- info: 'RedpandaTxnParity.marker_after_delete' depends on axioms: [propext] -/
#guard_msgs in #print axioms RedpandaTxnParity.marker_after_delete

/-- info: 'RedpandaGroupWire.legacyLeaderDifference' does not depend on any axioms -/
#guard_msgs in #print axioms RedpandaGroupWire.legacyLeaderDifference

/-- info: 'RedpandaGroupWire.repeatedDeletionSeesNewState' does not depend on any axioms -/
#guard_msgs in #print axioms RedpandaGroupWire.repeatedDeletionSeesNewState

/-- info: 'RedpandaGroupTxn.staleMarkerKeepsNewEnrollment' depends on axioms: [propext] -/
#guard_msgs in #print axioms RedpandaGroupTxn.staleMarkerKeepsNewEnrollment

/-- info: 'KStreams.SimWait.wake_in_order' depends on axioms: [propext] -/
#guard_msgs in #print axioms SimWait.wake_in_order
/-- info: 'KStreams.SimWait.no_missed_change' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms SimWait.no_missed_change
/-- info: 'KStreams.SimWait.return_preserves_other_waits' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms SimWait.return_preserves_other_waits

/-- info: 'KStreams.Protobuf.replayPreserves' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Protobuf.replayPreserves

/-- info: 'KStreams.Protobuf.borrowedProjection' does not depend on any axioms -/
#guard_msgs in #print axioms Protobuf.borrowedProjection
/-- info: 'KStreams.Protobuf.resumePreserves' depends on axioms: [propext] -/
#guard_msgs in #print axioms Protobuf.resumePreserves
/-- info: 'KStreams.Protobuf.badInput' depends on axioms: [propext] -/
#guard_msgs in #print axioms Protobuf.badInput
/-- info: 'KStreams.Protobuf.lostPayload' does not depend on any axioms -/
#guard_msgs in #print axioms Protobuf.lostPayload

end KStreams
