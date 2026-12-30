import KStreams.Example
import KStreams.Time
import KStreams.TaskTime
import KStreams.Ticks
import KStreams.Join
import KStreams.TableJoin
import KStreams.Windows
import KStreams.Merge
import KStreams.Later
import KStreams.Dedupe
import KStreams.Groups
import KStreams.Early
import KStreams.Memory
import KStreams.Wal
import KStreams.Lease
import KStreams.KafkaVersions
import KStreams.AtLeastOnce
import KStreams.LooseSink
import KStreams.Keys
import KStreams.Aborted
import KStreams.Events
import KStreams.Stores
import KStreams.Loading
import KStreams.Repartition
import KStreams.Sink
import KStreams.Outbox
import KStreams.SharedSink
import KStreams.Parking
import KStreams.Ownership
import KStreams.Resend

/-!
Fails to build if one of the main theorems depends on anything but the axioms of Lean itself. An unfinished
proof would show up here as `sorryAx`.
-/

namespace KStreams

/-- info: 'KStreams.Ticks.exactly_once' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ticks.exactly_once
/-- info: 'KStreams.Ticks.time_only' depends on axioms: [propext] -/
#guard_msgs in #print axioms Ticks.time_only

/-- info: 'KStreams.exactly_once' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms exactly_once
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
/-- info: 'KStreams.Loading.call_correct' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Loading.call_correct
/-- info: 'KStreams.Loading.call_ends' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Loading.call_ends
/-- info: 'KStreams.Loading.ignored_errors_are_wrong' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Loading.ignored_errors_are_wrong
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
/-- info: 'KStreams.Resend.six_are_too_many' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.six_are_too_many
/-- info: 'KStreams.Resend.Late.accepted_is_right' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Resend.Late.accepted_is_right
/-- info: 'KStreams.Resend.Late.same_epoch_is_wrong' depends on axioms: [propext] -/
#guard_msgs in #print axioms Resend.Late.same_epoch_is_wrong
/-- info: 'KStreams.Early.gone_is_right' does not depend on any axioms -/
#guard_msgs in #print axioms Early.gone_is_right
/-- info: 'KStreams.Early.gone_has_its_value' depends on axioms: [propext] -/
#guard_msgs in #print axioms Early.gone_has_its_value
/-- info: 'KStreams.Memory.dropping_changes_nothing' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms Memory.dropping_changes_nothing
/-- info: 'KStreams.Memory.growing_is_safe' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.growing_is_safe
/-- info: 'KStreams.Memory.arrives' depends on axioms: [propext, Quot.sound] -/
#guard_msgs in #print axioms Memory.arrives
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
/-- info: 'KStreams.Lease.impatient_ones_overlap' does not depend on any axioms -/
#guard_msgs in #print axioms Lease.impatient_ones_overlap
/-- info: 'KStreams.Lease.stopping_before_the_begin_says_nothing' does not depend on any axioms -/
#guard_msgs in #print axioms Lease.stopping_before_the_begin_says_nothing

/-- info: 'KStreams.KafkaVersions.unsupported_never_dispatches' does not depend on any axioms -/
#guard_msgs in #print axioms KafkaVersions.unsupported_never_dispatches

/-- info: 'KStreams.KafkaVersions.muted_never_dispatches' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.muted_never_dispatches

/-- info: 'KStreams.KafkaVersions.no_application_before_login' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.no_application_before_login
/-- info: 'KStreams.KafkaVersions.login_expires' depends on axioms: [propext] -/
#guard_msgs in #print axioms KafkaVersions.login_expires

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

end KStreams
