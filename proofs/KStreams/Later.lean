/-!
# Tables that are written less often (A-31)

About one key. The task notes that it has changed, and writes the newest value the next time that it is due. Everything
here is state of the task, so checkpoints and takeovers are covered by `Protocol`.
-/

namespace KStreams.Later

variable {V : Type}

structure State (V : Type) where
  value : Option V
  /-- The note that a reader has another value. -/
  changed : Bool
  shown : Option V
  /-- How often something was written. -/
  writes : Nat

inductive Event (V : Type)
  | change (v : Option V)
  | due

def step (s : State V) : Event V → State V
  | .change v => { s with value := v, changed := true }
  | .due => if s.changed then { s with changed := false, shown := s.value, writes := s.writes + 1 } else s

def run (events : List (Event V)) : State V := events.foldl step ⟨none, false, none, 0⟩

def isDue : Event V → Bool
  | .due => true
  | _ => false

theorem good (events : List (Event V)) :
    ((run events).changed = false → (run events).shown = (run events).value) ∧
    (run events).writes ≤ (events.filter isDue).length := by
  suffices h : ∀ s : State V, (s.changed = false → s.shown = s.value) →
      ((events.foldl step s).changed = false → (events.foldl step s).shown = (events.foldl step s).value) ∧
      (events.foldl step s).writes ≤ s.writes + (events.filter isDue).length by
    have := h ⟨none, false, none, 0⟩ (fun _ => rfl)
    simpa [run] using this
  induction events with
  | nil => exact fun _ h => ⟨h, Nat.le_refl _⟩
  | cons e es ih =>
    intro s h
    cases e with
    | change v => simpa [isDue, step] using ih (step s (.change v)) (by simp [step])
    | due =>
      have h1 := ih (step s .due) (by simp only [step]; split <;> simp_all)
      refine ⟨h1.1, Nat.le_trans h1.2 ?_⟩
      have : (step s .due).writes ≤ s.writes + 1 := by simp only [step]; split <;> simp
      simp only [isDue, List.filter_cons, ite_true, List.length_cons]
      omega

/-- **Nobody stays with an outdated value**: after each time that it is due, the newest one was written. And there is one
write at most for each of these times. -/
theorem nothing_stays_outdated (events : List (Event V)) :
    let s := run (events ++ [.due])
    s.shown = s.value ∧ s.writes ≤ (events.filter isDue).length + 1 := by
  intro s
  have h := good (events ++ [.due])
  refine ⟨h.1 ?_, by have := h.2; rw [List.filter_append, List.length_append] at this; exact this⟩
  simp only [run, List.foldl_append, List.foldl_cons, List.foldl_nil, step]
  split <;> simp_all

end KStreams.Later
