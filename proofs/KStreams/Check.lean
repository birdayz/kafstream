import KStreams.Example

/-!
Fails to build if one of the main theorems depends on anything but the axioms of Lean itself. An unfinished
proof would show up here as `sorryAx`.
-/

namespace KStreams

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

end KStreams
