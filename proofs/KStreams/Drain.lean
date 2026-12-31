/-!
# Draining a map in portions (F-3, T-16)

Keys are represented by their ranks in byte order. The cache and the database together give the live keys
(S-3). Loading, applying a checkpoint and dropping cache entries do not change this set. A forward drain
that started at the beginning can have old entries buffered. Its next key was first when the piece was read,
not necessarily when the entry is removed.
-/

namespace KStreams.Drain

structure Walk where
  stamp : Nat
  /-- All live keys at the start, less those removed since (by any handle). -/
  left : Nat → Prop

structure State where
  live : Nat → Prop
  /-- The first key that could still exist. Zero means no information. -/
  start : Nat
  writes : Nat
  walks : Nat → Walk

def replace (s : State) (d : Nat) (w : Walk) : Nat → Walk := fun i => if i = d then w else s.walks i

def removed (s : State) (k : Nat) : Nat → Walk := fun i =>
  { s.walks i with left := fun j => j ≠ k ∧ (s.walks i).left j }

inductive Step : State → State → Prop
  | put (s : State) (k : Nat) : Step s { s with
      live := fun j => j = k ∨ s.live j
      start := if k < s.start then 0 else s.start, writes := s.writes + 1 }
  /-- Also covers a drain from the back or from partway through the map. -/
  | remove (s : State) (k : Nat) : Step s { s with
      live := fun j => j ≠ k ∧ s.live j, walks := removed s k }
  | cache (s : State) : Step s s
  /-- A drain from the beginning skips the prefix. -/
  | beginDrain (s : State) (d : Nat) : Step s { s with
      walks := replace s d ⟨s.writes, fun j => s.start ≤ j ∧ s.live j⟩ }
  /-- Take the first remaining entry. After an intervening write we make no assumption about its order. -/
  | front (s : State) (d k : Nat) :
      ((s.walks d).stamp = s.writes → ∀ j, j < k → ¬(s.walks d).left j) →
      Step s { s with
        live := fun j => j ≠ k ∧ s.live j
        start := if (s.walks d).stamp = s.writes then k + 1 else s.start,
        walks := removed s k }

inductive Reachable : State → Prop
  /-- Also after a restart. No information survives. -/
  | start (live : Nat → Prop) : Reachable ⟨live, 0, 1, fun _ => ⟨0, fun _ => False⟩⟩
  | next {s t : State} : Reachable s → Step s t → Reachable t

theorem safe (s : State) (h : Reachable s) :
    (∀ j, s.live j → s.start ≤ j) ∧
    (∀ d, (s.walks d).stamp ≤ s.writes ∧
      ((s.walks d).stamp = s.writes → ∀ j, s.live j → (s.walks d).left j)) := by
  induction h with
  | start => simp
  | @next s t _ step ih =>
    obtain ⟨lower, current⟩ := ih
    cases step with
    | put k =>
      constructor
      · intro j live
        simp only at live ⊢
        split
        · omega
        · rcases live with rfl | old
          · omega
          · exact lower j old
      · intro d
        have := (current d).1
        simp only
        exact ⟨by omega, fun h => by omega⟩
    | remove k => exact ⟨fun j live => lower j live.2,
        fun d => ⟨(current d).1, fun eq j live => ⟨live.1, (current d).2 eq j live.2⟩⟩⟩
    | cache => exact ⟨lower, current⟩
    | beginDrain d =>
      refine ⟨lower, fun i => ?_⟩
      by_cases hi : i = d
      · simp only [replace, hi, ite_true]
        exact ⟨Nat.le_refl _, fun _ j live => ⟨lower j live, live⟩⟩
      · simpa only [replace, hi, ite_false] using current i
    | front d k first =>
      constructor
      · intro j live
        simp only at live ⊢
        split
        · rename_i eq
          have ne := live.1
          have seen := (current d).2 eq j live.2
          have : ¬ j < k := fun lt => first eq j lt seen
          omega
        · exact lower j live.2
      · exact fun i => ⟨(current i).1, fun eq j live => ⟨live.1, (current i).2 eq j live.2⟩⟩

theorem empty_prefix (s : State) (h : Reachable s) (j : Nat) (lt : j < s.start) : ¬s.live j :=
  fun live => Nat.not_le_of_lt lt ((safe s h).1 j live)

/-- A drain read keys 1 and 3. After it removed 1, somebody inserted 2. Publishing 3 would hide 2. -/
theorem buffered_key_alone_is_not_enough :
    ∃ s : State, Reachable s ∧ s.live 2 ∧ (s.walks 0).left 3 ∧ ¬(s.walks 0).left 2 := by
  let live := fun j : Nat => j = 1 ∨ j = 3
  have start := Reachable.next (.start live) (.beginDrain _ 0)
  have one := Reachable.next start (.front _ 0 1 (by simp [replace, live]))
  exact ⟨_, .next one (.put _ 2), by simp [removed, replace, live]⟩

end KStreams.Drain
