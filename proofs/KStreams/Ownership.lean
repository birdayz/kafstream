/-!
Who works on a task (R-16 in `docs/spec`).

That any number of owners do no harm is proven in `Task.lean`. But two that lock each other out all the time get nothing
done. This is about that: the group decides who has a task, and changes its mind. Instances get to know it late, lose
their membership, and go on in the meantime. Whoever takes the task over last is the only one who can commit.

The rule: an instance takes a task over **once** for each decision that gives it the task. After it was locked out, it
only tries again if the group confirms that the task is still its own.
-/

namespace KStreams.Ownership

open Classical

variable {I : Type}

structure Sys (I : Type) where
  /-- Whom the latest decision gives the task. -/
  owner : I
  /-- Who took it over last. The others are locked out. -/
  holder : Option I
  /-- Instances that were given the task by an older decision and have not used that yet. They may do so at any time,
  because they do not know better. -/
  late : List I

/-- What instances do while the group does not change its mind. With `stubborn`, one that is locked out takes the task
back without asking. -/
inductive Step (stubborn : Bool) : Sys I → Sys I → Prop where
  /-- An instance uses an old decision. -/
  | late {s} (i : I) (before after : List I) (h : s.late = before ++ i :: after) :
      Step stubborn s { s with holder := some i, late := before ++ after }
  /-- One gets to know that it is out of date before it does anything. -/
  | learn {s} (i : I) (before after : List I) (h : s.late = before ++ i :: after) :
      Step stubborn s { s with late := before ++ after }
  /-- The owner takes the task over, for the first time or again, because the group has confirmed it. -/
  | claim {s} (h : s.holder ≠ some s.owner) : Step stubborn s { s with holder := some s.owner }
  | takeBack {s} (hs : stubborn = true) (i : I) (h : s.holder ≠ some i) : Step stubborn s { s with holder := some i }

/-- How much can still happen. -/
noncomputable def left (s : Sys I) : Nat := 2 * s.late.length + if s.holder = some s.owner then 0 else 1

theorem step_uses_up {s s' : Sys I} (h : Step false s s') : left s' < left s := by
  cases h with
  | late i a b h => simp only [left, h, List.length_append, List.length_cons]; split <;> split <;> omega
  | learn i a b h => simp only [left, h, List.length_append, List.length_cons]; split <;> omega
  | claim h => simp [left, h]
  | takeBack hs => cases hs

inductive Run (stubborn : Bool) : Nat → Sys I → Sys I → Prop where
  | refl (s) : Run stubborn 0 s s
  | step {n s s' s''} (h : Run stubborn n s s') (hs : Step stubborn s' s'') : Run stubborn (n + 1) s s''

/-- **They do not fight forever.** After the last decision of the group, there are at most this many takeovers and
messages, in whatever order. -/
theorem fight_ends {n : Nat} {s s' : Sys I} (h : Run false n s s') : n + left s' ≤ left s := by
  induction h with
  | refl => omega
  | step _ hs ih => have := step_uses_up hs; omega

/-- **And then the right one has the task.** As long as somebody else has it, something can still happen. -/
theorem right_one_wins {s : Sys I} (h : ∀ s', ¬ Step false s s') : s.holder = some s.owner := by
  by_cases hc : s.holder = some s.owner
  · exact hc
  · exact absurd (.claim hc) (h _)

/-- The task is never without somebody who works on it, from the first takeover on. Losing the membership is not even a
step here, because it changes nothing. -/
theorem never_abandoned {b : Bool} {n : Nat} {s s' : Sys I} (h : Run b n s s') (hn : s.holder ≠ none) :
    s'.holder ≠ none := by
  induction h with
  | refl => exact hn
  | step _ hs ih => cases hs <;> first | exact ih hn | simp

/-- Two instances that take the task back without asking never stop. -/
theorem stubborn_ones_fight_forever (n : Nat) : ∃ s : Sys Bool, Run true n ⟨true, none, []⟩ s := by
  suffices h : ∃ s : Sys Bool, Run true n ⟨true, none, []⟩ s ∧ ∃ i, s.holder ≠ some i from h.imp fun _ h => h.1
  induction n with
  | zero => exact ⟨_, .refl _, true, by simp⟩
  | succ n ih =>
    obtain ⟨s, hs, i, hi⟩ := ih
    exact ⟨_, hs.step (.takeBack rfl i hi), !i, by simp⟩

end KStreams.Ownership
