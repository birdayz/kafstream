/-!
# Records of aborted transactions (K-2)

A fetch returns a part of the log, and a list of the transactions that were aborted: producer and first offset. The
client goes through the records and keeps the producers whose records it has to leave out. Everything here is below the
last stable offset, so each transaction has ended.
-/

namespace KStreams.Aborted

inductive Entry
  | data (producer : Nat)
  | marker (producer : Nat) (committed : Bool)
  deriving DecidableEq

abbrev Log := Nat → Entry

def isMarker (p : Nat) (e : Entry) : Prop := ∃ c, e = .marker p c

/-- A transaction of the producer `p`: its first record and its marker. -/
structure Txn (log : Log) (p first last : Nat) (committed : Bool) : Prop where
  le : first ≤ last
  begins : log first = .data p
  /-- It is the first one since the transaction before. -/
  isFirst : ∀ i, i < first → log i = .data p → ∃ j, i < j ∧ j < first ∧ isMarker p (log j)
  ends : log last = .marker p committed
  /-- The producer has only one at a time. -/
  inside : ∀ i, first ≤ i → i < last → ¬ isMarker p (log i)

/-- What the broker says for a fetch from `s` up to `e`: all that were aborted, begin before the end, and do not end
before the start. -/
def Listed (log : Log) (s e p first : Nat) : Prop :=
  ∃ last, Txn log p first last false ∧ s ≤ last ∧ first < e

/-- The producers that are left out at the offset `s + n`, as the client finds them. -/
def active (log : Log) (s e : Nat) : Nat → Nat → Prop
  | 0, p => ∃ first, first ≤ s ∧ Listed log s e p first
  | n + 1, p => active log s e n p ∧ log (s + n) ≠ .marker p false ∨ Listed log s e p (s + n + 1)

/-- These are the producers with an aborted transaction at that offset. -/
theorem active_iff (log : Log) (s e n p : Nat) (he : s + n < e) :
    active log s e n p ↔ ∃ first last, Txn log p first last false ∧ first ≤ s + n ∧ s + n ≤ last := by
  induction n with
  | zero =>
    constructor
    · rintro ⟨first, hf, last, t, hs, _⟩
      exact ⟨first, last, t, hf, hs⟩
    · rintro ⟨first, last, t, hf, hl⟩
      exact ⟨first, hf, last, t, hl, Nat.lt_of_le_of_lt hf he⟩
  | succ n ih =>
    have ih := ih (by omega)
    constructor
    · rintro (⟨ha, hm⟩ | ⟨last, t, hs, _⟩)
      · obtain ⟨first, last, t, hf, hl⟩ := ih.mp ha
        refine ⟨first, last, t, by omega, ?_⟩
        rcases Nat.lt_or_eq_of_le hl with hl | rfl
        · omega
        · exact absurd t.ends hm
      · exact ⟨_, last, t, by omega, by have := t.le; omega⟩
    · rintro ⟨first, last, t, hf, hl⟩
      rcases Nat.lt_or_eq_of_le hf with hf | hf
      · refine .inl ⟨ih.mpr ⟨first, last, t, by omega, by omega⟩, fun hm => ?_⟩
        exact t.inside (s + n) (by omega) (by omega) ⟨false, hm⟩
      · refine .inr ⟨last, ?_, by omega, by omega⟩
        have : first = s + n + 1 := by omega
        exact this ▸ t

/-- The next marker of the producer says what became of the record at `i`. -/
def Ends (log : Log) (p i : Nat) (committed : Bool) : Prop :=
  ∃ last, i < last ∧ log last = .marker p committed ∧ ∀ j, i ≤ j → j < last → ¬ isMarker p (log j)

/-- Its transaction begins somewhere at or before it. -/
theorem has_begin {log : Log} {p last : Nat} {c : Bool} (hl : log last = .marker p c) (i : Nat)
    (hd : log i = .data p) (hi : i < last) (hn : ∀ j, i ≤ j → j < last → ¬ isMarker p (log j)) :
    ∃ first, first ≤ i ∧ Txn log p first last c := by
  induction i using Nat.strongRecOn with
  | ind i ih =>
    by_cases h : ∃ j, j < i ∧ log j = .data p ∧ ∀ k, j < k → k < i → ¬ isMarker p (log k)
    · obtain ⟨j, hj, hjd, hjn⟩ := h
      obtain ⟨first, hf, t⟩ := ih j hj hjd (by omega) fun k hk hkl => by
        rcases Nat.lt_or_ge k i with h1 | h1
        · rcases Nat.lt_or_eq_of_le hk with h2 | rfl
          · exact hjn k h2 h1
          · rintro ⟨c, hc⟩; rw [hjd] at hc; cases hc
        · exact hn k h1 hkl
      exact ⟨first, by omega, t⟩
    · refine ⟨i, Nat.le_refl _, Nat.le_of_lt hi, hd, fun j hj hjd => ?_, hl, hn⟩
      exact Classical.byContradiction fun hc => h ⟨j, hj, hjd, fun k h1 h2 h3 => hc ⟨k, h1, h2, h3⟩⟩

theorem one_end {log : Log} {p i : Nat} {c c' : Bool} (h : Ends log p i c) (h' : Ends log p i c') : c = c' := by
  obtain ⟨l, hi, hl, hn⟩ := h
  obtain ⟨l', hi', hl', hn'⟩ := h'
  rcases Nat.lt_trichotomy l l' with h | rfl | h
  · exact absurd ⟨c, hl⟩ (hn' l (by omega) h)
  · rw [hl] at hl'; cases hl'; rfl
  · exact absurd ⟨c', hl'⟩ (hn l' (by omega) h)

/-- **A record is left out exactly if its transaction was aborted**, wherever the fetch begins. -/
theorem exactly_the_committed (log : Log) (s e n p : Nat) (he : s + n < e) (hd : log (s + n) = .data p) {c : Bool}
    (ends : Ends log p (s + n) c) : ¬ active log s e n p ↔ c = true := by
  rw [active_iff log s e n p he]
  constructor
  · intro h
    cases c with
    | true => rfl
    | false =>
      obtain ⟨last, hi, hl, hn⟩ := ends
      obtain ⟨first, hf, t⟩ := has_begin hl (s + n) hd hi hn
      exact absurd ⟨first, last, t, hf, Nat.le_of_lt hi⟩ h
  · rintro rfl ⟨first, last, t, hf, hl⟩
    have : Ends log p (s + n) false := by
      refine ⟨last, ?_, t.ends, fun j hj hlt => t.inside j (by omega) hlt⟩
      rcases Nat.lt_or_eq_of_le hl with h | h
      · exact h
      · rw [h, t.ends] at hd; cases hd
    exact absurd (one_end ends this) (by decide)

end KStreams.Aborted
