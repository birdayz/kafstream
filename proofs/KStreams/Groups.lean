/-!
# Tables that are grouped by another key (W-14)

The task of each key remembers what it has last sent, and to which group. If that changes, it takes the old value back and
gives the new one. The groups are independent of each other, so this is about one of them: the value of a key is `none` as
long as it is in another group. The messages of each task arrive in their order, and those of different tasks in any
order.
-/

namespace KStreams.Groups

/-- An aggregation that can take back a value. -/
structure Reversible (V S : Type) where
  empty : S
  add : S → V → S
  remove : S → V → S
  any_order : ∀ s a b, add (add s a) b = add (add s b) a
  undo : ∀ s a, remove (add s a) a = s

structure Change (K V : Type) where
  key : K
  old : Option V
  new : Option V

structure State (K V W S : Type) where
  /-- What the task of each key remembers. -/
  sent : K → Option V
  queue : W → List (Change K V)
  members : Nat
  state : S
  /-- A value was taken back that was not there. The application would stop. -/
  failed : Bool

inductive Event (K V W : Type)
  | change (k : K) (new : Option V)
  | receive (w : W)

variable {K V W S : Type} [DecidableEq K] [DecidableEq V] [DecidableEq W]
variable (g : Reversible V S) (owner : K → W)

def takeBack (s : State K V W S) : Option V → State K V W S
  | none => s
  | some v =>
    if s.members = 0 then { s with failed := true }
    else { s with members := s.members - 1, state := g.remove s.state v }

def give (s : State K V W S) : Option V → State K V W S
  | none => s
  | some v => { s with members := s.members + 1, state := g.add s.state v }

/-- Without members, the state is deleted, and begins again from nothing. -/
def tidy (s : State K V W S) : State K V W S :=
  if s.members = 0 then { s with state := g.empty } else s

def step (s : State K V W S) : Event K V W → State K V W S
  | .change k new =>
    if s.sent k = new then s
    else { s with
      sent := fun x => if x = k then new else s.sent x
      queue := fun w => if w = owner k then s.queue w ++ [⟨k, s.sent k, new⟩] else s.queue w }
  | .receive w => match s.queue w with
    | [] => s
    | c :: rest =>
      tidy g (give g (takeBack g { s with queue := fun x => if x = w then rest else s.queue x } c.old) c.new)

def init : State K V W S := ⟨fun _ => none, fun _ => [], 0, g.empty, false⟩

/-- The changes of `k` in a queue lead from one value to the other. -/
def Leads (k : K) : Option V → List (Change K V) → Option V → Prop
  | a, [], b => a = b
  | a, c :: q, b => if c.key = k then c.old = a ∧ Leads k c.new q b else Leads k a q b

def total (l : List (K × V)) : S := l.foldl (fun s m => g.add s m.2) g.empty

/-- `l` are the members whose values are in the state. -/
structure Good (s : State K V W S) (l : List (K × V)) : Prop where
  once : (l.map Prod.fst).Nodup
  owned : ∀ w, ∀ c ∈ s.queue w, owner c.key = w
  leads : ∀ k, ∃ a, (∀ v, (k, v) ∈ l ↔ a = some v) ∧ Leads k a (s.queue (owner k)) (s.sent k)
  members : s.members = l.length
  state : s.state = total g l
  fine : s.failed = false

omit [DecidableEq K] [DecidableEq V] in
theorem pull (l : List (K × V)) (s : S) (v : V) :
    l.foldl (fun s m => g.add s m.2) (g.add s v) = g.add (l.foldl (fun s m => g.add s m.2) s) v := by
  induction l generalizing s with
  | nil => rfl
  | cons m l ih => simp only [List.foldl_cons]; rw [g.any_order, ih]

omit [DecidableEq K] [DecidableEq V] in
theorem total_mid (a b : List (K × V)) (m : K × V) : total g (a ++ m :: b) = g.add (total g (a ++ b)) m.2 := by
  simp only [total, List.foldl_append, List.foldl_cons]
  exact pull g b _ m.2

theorem leads_append (k : K) (q : List (Change K V)) (a b : Option V) (c : Change K V) (h : Leads k a q b) :
    Leads k a (q ++ [c]) (if c.key = k then c.new else b) ∨ c.key = k ∧ c.old ≠ b := by
  induction q generalizing a with
  | nil =>
    simp only [Leads] at h
    subst h
    by_cases hk : c.key = k
    · by_cases ho : c.old = a
      · left; simp [Leads, hk, ho]
      · right; exact ⟨hk, ho⟩
    · left; simp [Leads, hk]
  | cons d q ih =>
    simp only [Leads, List.cons_append] at h ⊢
    by_cases hd : d.key = k
    · simp only [hd, ite_true] at h ⊢
      rcases ih _ h.2 with h' | h'
      · exact .inl ⟨h.1, h'⟩
      · exact .inr h'
    · simp only [hd, ite_false] at h ⊢
      exact ih _ h

theorem good_change (s : State K V W S) (l : List (K × V)) (k : K) (new : Option V) (h : Good g owner s l) :
    Good g owner (step g owner s (.change k new)) l := by
  simp only [step]
  split
  · exact h
  · refine ⟨h.once, ?_, ?_, h.members, h.state, h.fine⟩
    · intro w c hc
      simp only at hc
      split at hc
      · rename_i hw
        rcases List.mem_append.mp hc with hc | hc
        · exact h.owned w c hc
        · rw [List.mem_singleton.mp hc]; exact hw.symm
      · exact h.owned w c hc
    · intro x
      obtain ⟨a, ha, hl⟩ := h.leads x
      refine ⟨a, ha, ?_⟩
      by_cases hx : x = k
      · subst hx
        rcases leads_append x _ _ _ ⟨x, s.sent x, new⟩ hl with h' | h'
        · simpa using h'
        · exact absurd rfl h'.2
      · simp only [hx, ite_false]
        split
        · rcases leads_append x _ _ _ ⟨k, s.sent k, new⟩ hl with h' | h'
          · simpa [Ne.symm hx] using h'
          · exact absurd h'.1.symm hx
        · exact hl

omit [DecidableEq K] [DecidableEq V] [DecidableEq W] in
/-- What `takeBack` and `give` do to the members. -/
theorem replaced (s : State K V W S) (l : List (K × V)) (k : K) (a new : Option V)
    (once : (l.map Prod.fst).Nodup) (ha : ∀ v, (k, v) ∈ l ↔ a = some v)
    (hm : s.members = l.length) (hs : s.state = total g l) (hf : s.failed = false) :
    ∃ l' : List (K × V),
      let s' := tidy g (give g (takeBack g s a) new)
      (l'.map Prod.fst).Nodup ∧ (∀ v, (k, v) ∈ l' ↔ new = some v) ∧ (∀ x v, x ≠ k → ((x, v) ∈ l' ↔ (x, v) ∈ l)) ∧
        s'.members = l'.length ∧ s'.state = total g l' ∧ s'.failed = false ∧ s'.queue = s.queue ∧ s'.sent = s.sent := by
  -- Without the old value.
  have h1 : ∃ l1 : List (K × V), (l1.map Prod.fst).Nodup ∧ k ∉ l1.map Prod.fst ∧
      (∀ x v, x ≠ k → ((x, v) ∈ l1 ↔ (x, v) ∈ l)) ∧ (takeBack g s a).members = l1.length ∧
      (takeBack g s a).state = total g l1 ∧ (takeBack g s a).failed = false ∧
      (takeBack g s a).queue = s.queue ∧ (takeBack g s a).sent = s.sent := by
    cases a with
    | none =>
      refine ⟨l, once, ?_, fun _ _ _ => Iff.rfl, hm, hs, hf, rfl, rfl⟩
      intro hk
      obtain ⟨⟨k', v⟩, hv, rfl⟩ := List.mem_map.mp hk
      exact absurd ((ha v).mp hv) (by simp)
    | some v =>
      obtain ⟨b, c, rfl⟩ := List.append_of_mem ((ha v).mpr rfl)
      have hn : s.members ≠ 0 := by rw [hm]; simp
      simp only [List.map_append, List.map_cons, List.nodup_append, List.nodup_cons, List.mem_cons] at once
      refine ⟨b ++ c, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
      · simp only [List.map_append, List.nodup_append]
        exact ⟨once.1, once.2.1.2, fun x hx y hy => once.2.2 x hx y (.inr hy)⟩
      · simp only [List.map_append, List.mem_append, not_or]
        exact ⟨fun hk => once.2.2 k hk k (.inl rfl) rfl, once.2.1.1⟩
      · intro x w hx
        simp [hx]
      · simp only [takeBack, hn, ite_false]; rw [hm]; simp
      · simp only [takeBack, hn, ite_false]; rw [hs, total_mid, g.undo]
      · simp only [takeBack, hn, ite_false]; exact hf
      · simp only [takeBack, hn, ite_false]
      · simp only [takeBack, hn, ite_false]
  obtain ⟨l1, n1, k1, o1, m1, s1, f1, q1, e1⟩ := h1
  generalize takeBack g s a = t at m1 s1 f1 q1 e1
  cases new with
  | none =>
    refine ⟨l1, n1, ?_, o1, ?_⟩
    · intro v
      simp only [reduceCtorEq, iff_false]
      exact fun hv => k1 (List.mem_map.mpr ⟨_, hv, rfl⟩)
    · simp only [give, tidy]
      by_cases h0 : t.members = 0
      · simp only [h0, ite_true]
        have : l1 = [] := List.eq_nil_of_length_eq_zero (m1 ▸ h0)
        subst this
        exact ⟨h0 ▸ m1, rfl, f1, q1, e1⟩
      · simp only [h0, ite_false]
        exact ⟨m1, s1, f1, q1, e1⟩
  | some v =>
    refine ⟨l1 ++ [(k, v)], ?_, ?_, ?_, ?_⟩
    · simp only [List.map_append, List.nodup_append, List.map_cons, List.map_nil]
      refine ⟨n1, by simp, ?_⟩
      intro x hx y hy he
      rw [List.mem_singleton] at hy
      exact k1 (hy ▸ he ▸ hx)
    · intro w
      have : (k, w) ∉ l1 := fun hw => k1 (List.mem_map.mpr ⟨_, hw, rfl⟩)
      simp [this, eq_comm]
    · intro x w hx
      rw [← o1 x w hx]
      simp [hx]
    · have : (give g t (some v)).members ≠ 0 := by simp [give]
      simp only [tidy, this, ite_false]
      refine ⟨by simp [give, m1], ?_, f1, q1, e1⟩
      have h := total_mid g l1 [] (k, v)
      simp only [List.append_nil] at h
      simp only [give, s1, h]

theorem good_receive (s : State K V W S) (l : List (K × V)) (w : W) (h : Good g owner s l) :
    ∃ l', Good g owner (step g owner s (.receive w)) l' := by
  simp only [step]
  split
  · exact ⟨l, h⟩
  · rename_i c rest hq
    have hw : owner c.key = w := h.owned w c (by rw [hq]; exact List.mem_cons_self ..)
    obtain ⟨a, ha, hl⟩ := h.leads c.key
    rw [hw, hq] at hl
    simp only [Leads, ite_true] at hl
    obtain ⟨rfl, hl⟩ := hl
    obtain ⟨l', n', k', o', m', s', f', q', e'⟩ :=
      replaced g { s with queue := fun x => if x = w then rest else s.queue x } l c.key c.old c.new h.once ha
        h.members h.state h.fine
    refine ⟨l', n', ?_, ?_, m', s', f'⟩
    · intro x d hd
      rw [q'] at hd
      simp only at hd
      split at hd
      · rename_i hx; subst hx
        exact h.owned x d (by rw [hq]; exact List.mem_cons_of_mem _ hd)
      · exact h.owned x d hd
    · intro x
      rw [q', e']
      by_cases hx : x = c.key
      · subst hx
        exact ⟨c.new, k', by simpa [hw] using hl⟩
      · obtain ⟨b, hb, hlb⟩ := h.leads x
        refine ⟨b, fun v => (o' x v hx).trans (hb v), ?_⟩
        by_cases hox : owner x = w
        · rw [hox, hq] at hlb
          simpa [Leads, hox, Ne.symm hx] using hlb
        · simpa [hox] using hlb

/-- Whatever happens in whatever order, nothing is taken back that is not there. When all messages have arrived, the state
is that of the values that the keys have now, each of them once. -/
theorem group_is_its_members (events : List (Event K V W)) :
    let s := events.foldl (step g owner) (init g)
    s.failed = false ∧ ((∀ w, s.queue w = []) →
      ∃ l : List (K × V), (l.map Prod.fst).Nodup ∧ (∀ k v, (k, v) ∈ l ↔ s.sent k = some v) ∧
        s.members = l.length ∧ s.state = l.foldl (fun s m => g.add s m.2) g.empty) := by
  have h : ∀ (s : State K V W S) l, Good g owner s l → ∃ l', Good g owner (events.foldl (step g owner) s) l' := by
    induction events with
    | nil => exact fun s l h => ⟨l, h⟩
    | cons e es ih =>
      intro s l h
      rw [List.foldl_cons]
      cases e with
      | change k new => exact ih _ l (good_change g owner s l k new h)
      | receive w =>
        obtain ⟨l', h'⟩ := good_receive g owner s l w h
        exact ih _ l' h'
  obtain ⟨l, h⟩ := h (init g) [] ⟨by simp, by simp [init], fun k => ⟨none, by simp, rfl⟩, rfl, rfl, rfl⟩
  refine ⟨h.fine, fun hq => ⟨l, h.once, ?_, h.members, h.state⟩⟩
  intro k v
  obtain ⟨a, ha, hl⟩ := h.leads k
  rw [hq] at hl
  simp only [Leads] at hl
  exact hl ▸ ha v

/-- If an error of a change is skipped, the group stays wrong for good: here a value that did not fit is taken back later.
So such an error has to stop the application. -/
theorem skipping_is_wrong :
    let g : Reversible Int Int := ⟨0, (· + ·), (· - ·), by intros; omega, by intros; omega⟩
    let all : List (Event Bool Int Unit) :=
      [.change true (some 5), .change false (some 7), .receive (), .receive (), .change false none]
    let s := all.foldl (step g fun _ => ()) (init g)
    -- The 7 was skipped, and is taken back.
    (step g (fun _ => ()) { s with state := 5, members := 1 } (.receive ())).state ≠ 5 := by
  decide

end KStreams.Groups
