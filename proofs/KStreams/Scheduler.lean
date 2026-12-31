/-!
The ready line (H-2, H-4, H-5). Changes under the lock take place one after the other.
A worker polls outside the lock. A wake can come at any point in that turn.
-/

namespace KStreams.Scheduler

/-- One live task: a worker has it, it has been woken, how often it is in the line. -/
structure Task where
  busy : Bool
  again : Bool
  places : Nat

def start : Task := ⟨false, true, 1⟩

def wake (t : Task) : Task :=
  if t.again then t else ⟨t.busy, true, if t.busy then t.places else t.places + 1⟩

def giveBack (t : Task) : Task := ⟨false, t.again, t.places + t.again.toNat⟩

/-- Completion removes the task. These are all the steps that leave it alive. -/
inductive Live : Task → Prop where
  | new : Live start
  | ring {t} : Live t → Live (wake t)
  | take {t} : Live t → t.places > 0 → Live ⟨true, false, t.places - 1⟩
  | pending {t} : Live t → t.busy → Live (giveBack t)

/-- No second worker can take a busy task. While idle it has exactly one place if it was woken. -/
theorem one_place {t : Task} (h : Live t) : t.places = if t.busy then 0 else t.again.toNat := by
  induction h with
  | new => rfl
  | @ring t _ ih =>
    cases t with
    | mk b a n => cases b <;> cases a <;> simp_all [wake]
  | @take t _ ready ih =>
    cases t with
    | mk b a n => cases b <;> cases a <;> simp_all
  | pending _ busy ih => simp_all [giveBack]

/-- After a wake, either already in the line or put there when the poll returns Pending. -/
theorem wake_counted {t : Task} (h : Live t) :
    (if t.busy then giveBack (wake t) else wake t).places = 1 := by
  have p := one_place h
  cases t with
  | mk b a n => cases b <;> cases a <;> simp_all [wake, giveBack]

/-- Admission and shutdown under the same lock (H-7). `none` is the closed queue. -/
def admit : Option (List Task) → Option (List Task) := Option.map (start :: ·)

theorem shutdown_is_final (late : Nat) :
    (List.range late).foldl (fun q _ => admit q) none = none := by
  induction late with
  | zero => rfl
  | succ n ih =>
    rw [List.range_succ, List.foldl_append, ih]
    rfl

/-- Fix one ready task with score `goal`. Count how many turns the other tasks can still get before it.
Scores are time charged in whole units. A turn costs at least one unit, whatever its weight. Count that
unit as soon as the task is taken: it cannot be chosen again until it has paid. Waiting can only raise
its score. Include even those still asleep or yet to arrive, with a lower bound for their score. -/
def room (goal : Nat) (others : List Nat) : Nat :=
  (others.map (fun used => goal + 1 - used)).sum

/-- Even allowing any tie break, whoever goes first cannot have used more than `goal`. -/
inductive Passed (goal : Nat) : List Nat → Nat → Prop where
  | stop (others) : Passed goal others 0
  | turn (left right : List Nat) (used next n : Nat) : used ≤ goal → used < next →
      Passed goal (left ++ next :: right) n → Passed goal (left ++ used :: right) (n + 1)

theorem finite_wait {goal n : Nat} {others : List Nat} (h : Passed goal others n) : n ≤ room goal others := by
  induction h with
  | stop => exact Nat.zero_le _
  | turn _ _ _ _ _ _ _ _ ih =>
    simp [room] at ih ⊢
    omega

end KStreams.Scheduler
