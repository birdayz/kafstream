import KStreams.Basic

/-!
# Joins of two tables (J-7, J-8)

The result has no state of its own. Whenever a side changes, the task computes the result for that key and keeps it
until the next checkpoint, together with whether the key had a result at the last one. This is about a single key.
-/

namespace KStreams.TableJoin

variable {A B C : Type}

structure State (A B C : Type) where
  left : Option A
  right : Option B
  /-- The newest result since the last checkpoint, and whether there was one before the first change after it. -/
  kept : Option (Option C × Bool)
  /-- What a reader of the topic sees. -/
  shown : Option C
  /-- Deletions of what was not there. -/
  pointless : Nat

inductive Event (A B : Type)
  | left (a : Option A)
  | right (b : Option B)
  | checkpoint

variable (f : Option A → Option B → Option C)

/-- `was` is whether there was a result before this change. -/
def keep (s : State A B C) (was : Bool) : State A B C :=
  let now := f s.left s.right
  if !was && now.isNone then s
  else { s with kept := some (now, (s.kept.map Prod.snd).getD was) }

def step (s : State A B C) : Event A B → State A B C
  | .left a => keep f { s with left := a } (f s.left s.right).isSome
  | .right b => keep f { s with right := b } (f s.left s.right).isSome
  | .checkpoint => match s.kept with
    | none => s
    | some (now, was) =>
      if now.isNone && !was then { s with kept := none }
      else { s with
        kept := none
        shown := now
        pointless := if now.isNone && s.shown.isNone then s.pointless + 1 else s.pointless }

def run (events : List (Event A B)) : State A B C := events.foldl (step f) ⟨none, none, none, none, 0⟩

structure Good (s : State A B C) : Prop where
  same : s.kept = none → s.shown = f s.left s.right
  kept : ∀ now was, s.kept = some (now, was) → now = f s.left s.right ∧ was = s.shown.isSome
  pointless : s.pointless = 0

theorem keep_good {s : State A B C} (l : Option A) (r : Option B) (h : Good f s) :
    Good f (keep f { s with left := l, right := r } (f s.left s.right).isSome) := by
  unfold keep
  simp only
  split
  · rename_i hn
    simp only [Bool.and_eq_true, Bool.not_eq_true', Option.isSome_eq_false_iff, Option.isNone_iff_eq_none] at hn
    refine ⟨fun hk => ?_, fun now was hk => ?_, h.pointless⟩
    · show s.shown = f l r
      rw [h.same hk, hn.1, hn.2]
    · obtain ⟨h1, h2⟩ := h.kept now was hk
      exact ⟨by rw [h1, hn.1]; exact hn.2.symm, h2⟩
  · refine ⟨fun hk => by simp at hk, fun now was hk => ?_, h.pointless⟩
    simp only [Option.some.injEq, Prod.mk.injEq] at hk
    refine ⟨hk.1.symm, ?_⟩
    rw [← hk.2]
    show _ = s.shown.isSome
    cases hs : s.kept with
    | none => simp [h.same hs]
    | some x => simp [(h.kept x.1 x.2 hs).2]

theorem good (start : f none none = none) (events : List (Event A B)) : Good f (run f events) := by
  suffices h : ∀ s : State A B C, Good f s → Good f (events.foldl (step f) s) from
    h _ ⟨fun _ => start.symm, by simp, rfl⟩
  induction events with
  | nil => exact fun _ h => h
  | cons e es ih =>
    intro s h
    refine ih _ ?_
    cases e with
    | left a => exact keep_good f a s.right h
    | right b => exact keep_good f s.left b h
    | checkpoint =>
      unfold step
      simp only
      split
      · exact h
      · rename_i now was hk
        obtain ⟨h1, h2⟩ := h.kept now was hk
        split
        · rename_i hn
          simp only [Bool.and_eq_true, Bool.not_eq_true', Option.isNone_iff_eq_none] at hn
          refine ⟨fun _ => ?_, by simp, h.pointless⟩
          show s.shown = f s.left s.right
          rw [← h1, hn.1]
          rw [hn.2] at h2
          simpa using h2.symm
        · rename_i hn
          refine ⟨fun _ => h1, by simp, ?_⟩
          show (if now.isNone && s.shown.isNone then _ else _) = 0
          split
          · rename_i hp
            simp only [Bool.and_eq_true, Option.isNone_iff_eq_none] at hp
            rw [hp.2] at h2
            simp [hp.1, h2] at hn
          · exact h.pointless

/-- **After each checkpoint, a reader has the function of both sides**, and was never told to delete what was not there. -/
theorem shows_both_sides (start : f none none = none) (events : List (Event A B)) :
    let s := run f (events ++ [.checkpoint])
    s.shown = f s.left s.right ∧ s.pointless = 0 := by
  intro s
  have h : Good f s := good f start _
  refine ⟨h.same ?_, h.pointless⟩
  show (run f (events ++ [.checkpoint])).kept = none
  unfold run
  rw [List.foldl_append]
  generalize events.foldl (step f) _ = t
  simp only [List.foldl_cons, List.foldl_nil, step]
  split
  · assumption
  · split <;> rfl

end KStreams.TableJoin
