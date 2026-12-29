/-!
# The write-ahead log (C-8, C-9, C-10, C-14)

One task, and any number of owners at the same time: dead ones, some that hang and go on later, and some that are just taking
over. What a checkpoint changes is written to an object of the log. A commit in Kafka names the objects of all checkpoints
that are not in the tables yet. SlateDB writes tables whenever it wants, from what it was given after a commit.

`hist k` is what the state was at the committed checkpoint `k`. It is only there to say what is right.
-/

namespace KStreams.Wal

variable {S : Type}

def upd {A : Type} (f : Nat → A) (i : Nat) (x : A) : Nat → A := fun j => if j = i then x else f j

@[simp] theorem upd_same {A : Type} (f : Nat → A) (i : Nat) (x : A) : upd f i x i = x := by simp [upd]

theorem upd_other {A : Type} (f : Nat → A) {i j : Nat} (x : A) (h : j ≠ i) : upd f i x j = f j := by simp [upd, h]

/-- An owner that works. -/
structure Run (S : Type) where
  /-- Its last checkpoint, what that has named, and the state. -/
  n : Nat
  names : Nat → Option Nat
  st : S
  /-- An object that is written, and that no commit names yet. -/
  pending : Option (Nat × (S → S))
  /-- What SlateDB has been given, and what is not in a table yet. Older ones first. -/
  rolled : List (Nat × S)

inductive Phase (S : Type)
  | out
  /-- Has the database. -/
  | opened
  /-- Has the producer too, and has read this commit. -/
  | claimed (n : Nat) (names : Nat → Option Nat)
  | running (r : Run S)

structure World (S : Type) where
  /-- Objects: what a checkpoint does to the state. -/
  log : Nat → Option (S → S)
  used : Nat → Prop
  /-- The last commit. -/
  n : Nat
  names : Nat → Option Nat
  /-- The tables have everything up to this checkpoint. -/
  upto : Nat
  table : S
  hist : Nat → S
  /-- Who has opened the database last, and who has the producer. -/
  db : Nat
  prod : Nat
  own : Nat → Phase S

/-- The tables, and then so many checkpoints from the log. `none` if something is missing. -/
def replay (log : Nat → Option (S → S)) (names : Nat → Option Nat) (upto : Nat) (table : S) : Nat → Option S
  | 0 => some table
  | d + 1 => (replay log names upto table d).bind fun s =>
      (names (upto + d + 1)).bind fun id => (log id).map fun f => f s

/-- What the next commit names. It leaves out those up to `k`. -/
def named (r : Run S) (id k : Nat) : Nat → Option Nat :=
  fun j => if j = r.n + 1 then some id else if j ≤ k then none else r.names j

inductive Step : World S → World S → Prop
  /-- From here on, nobody else can add tables. -/
  | opens (w : World S) (i : Nat) : Step w { w with db := i, own := upd w.own i .opened }
  /-- From here on, nobody else can commit. What it reads is the last commit. -/
  | claims (w : World S) (i : Nat) : w.own i = .opened →
      Step w { w with prod := i, own := upd w.own i (.claimed w.n w.names) }
  /-- It replays what the tables do not have, and writes a table. That fails if somebody else has opened the database. -/
  | recovers (w : World S) (i n : Nat) (names : Nat → Option Nat) (s : S) : w.own i = .claimed n names → w.db = i →
      replay w.log names w.upto w.table (n - w.upto) = some s →
      Step w { w with upto := n, table := s, own := upd w.own i (.running ⟨n, names, s, none, []⟩) }
  /-- Anybody can write objects, also somebody who was replaced. No two have the same name. -/
  | saves (w : World S) (i : Nat) (r : Run S) (id : Nat) (f : S → S) : w.own i = .running r → r.pending = none → ¬ w.used id →
      Step w { w with log := upd w.log id (some f), used := fun j => j = id ∨ w.used j,
                      own := upd w.own i (.running { r with pending := some (id, f) }) }
  /-- Leaves out some of the places that the tables have. What an owner knows about the tables can be old, but they only
  get more. -/
  | commits (w : World S) (i : Nat) (r : Run S) (id k : Nat) (f : S → S) : w.own i = .running r →
      r.pending = some (id, f) → w.prod = i → k ≤ w.upto →
      Step w { w with n := r.n + 1, names := named r id k, hist := upd w.hist (r.n + 1) (f r.st),
                      own := upd w.own i (.running { r with n := r.n + 1, names := named r id k, st := f r.st, pending := none }) }
  /-- Gives SlateDB the state of the last commit. That is only in memory. -/
  | rolls (w : World S) (i : Nat) (r : Run S) : w.own i = .running r →
      Step w { w with own := upd w.own i (.running { r with rolled := r.rolled ++ [(r.n, r.st)] }) }
  /-- SlateDB writes a table, whenever it wants. -/
  | flushes (w : World S) (i : Nat) (r : Run S) (k : Nat) (s : S) (rest : List (Nat × S)) : w.own i = .running r →
      r.rolled = (k, s) :: rest → w.db = i →
      Step w { w with upto := k, table := s, own := upd w.own i (.running { r with rolled := rest }) }
  /-- Deletes an object that the last commit does not name. It is so old that nobody is still about to name it. -/
  | cleans (w : World S) (id : Nat) : (∀ k, w.names k ≠ some id) →
      (∀ i r f, w.own i = .running r → r.pending ≠ some (id, f)) → Step w { w with log := upd w.log id none }
  | crashes (w : World S) (i : Nat) : Step w { w with own := upd w.own i .out }

inductive Reachable (s : S) : World S → Prop
  | start : Reachable s ⟨fun _ => none, fun _ => False, 0, fun _ => none, 0, s, fun _ => s, 0, 0, fun _ => .out⟩
  | next {w v : World S} : Reachable s w → Step w v → Reachable s v

structure Good (w : World S) : Prop where
  le : w.upto ≤ w.n
  tab : w.table = w.hist w.upto
  named : ∀ k id, w.names k = some id → w.used id ∧ k ≤ w.n ∧ 0 < k ∧ ∃ f, w.log id = some f ∧ w.hist k = f (w.hist (k - 1))
  all : ∀ k, w.upto < k → k ≤ w.n → w.names k ≠ none
  /-- Whoever can commit or add tables knows what is committed. -/
  cur : ∀ i r, w.own i = .running r → w.prod = i ∨ w.db = i → r.n = w.n ∧ r.names = w.names ∧ r.st = w.hist w.n
  read : ∀ i n names, w.own i = .claimed n names → w.db = i → n = w.n ∧ names = w.names
  /-- If somebody can commit, nobody else is about to work with the database. -/
  one : ∀ p r, w.own p = .running r → w.prod = p →
    (∃ n names, w.own w.db = .claimed n names) ∨ (∃ r', w.own w.db = .running r') → p = w.db
  pend : ∀ i r id f, w.own i = .running r → r.pending = some (id, f) → w.used id ∧ w.log id = some f
  past : ∀ i r, w.own i = .running r → r.n ≤ w.n ∧ r.st = w.hist r.n ∧ ∀ p ∈ r.rolled, p.1 ≤ r.n ∧ p.2 = w.hist p.1
  order : ∀ i r, w.own i = .running r → w.db = i → (∀ p ∈ r.rolled, w.upto ≤ p.1) ∧ r.rolled.Pairwise (fun a b => a.1 ≤ b.1)

theorem replays (w : World S) (g : Good w) : ∀ d, w.upto + d ≤ w.n →
    replay w.log w.names w.upto w.table d = some (w.hist (w.upto + d)) := by
  intro d
  induction d with
  | zero => intro _; simp [replay, g.tab]
  | succ d ih =>
    intro h
    have hd := ih (by omega)
    cases hn : w.names (w.upto + d + 1) with
    | none => exact absurd hn (g.all _ (by omega) (by omega))
    | some id =>
      obtain ⟨-, -, -, f, hf, hh⟩ := g.named _ _ hn
      have e : w.upto + (d + 1) = w.upto + d + 1 := by omega
      simp only [replay, hd, hn, hf, Option.bind_some, Option.map_some, e, hh]
      simp

theorem good_start (s : S) :
    Good (⟨fun _ => none, fun _ => False, 0, fun _ => none, 0, s, fun _ => s, 0, 0, fun _ => .out⟩ : World S) := by
  constructor <;> simp
  intro k h1 h2; omega

theorem good_step {w v : World S} (g : Good w) (h : Step w v) : Good v := by
  cases h with
  | opens i =>
    refine ⟨g.le, g.tab, g.named, g.all, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro j r hj hp
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj
        exact g.cur j r hj (hp.imp_right fun h => absurd h.symm e)
    · intro j n names hj hd; subst hd; simp at hj
    · intro p r hp _ hd; simp at hd
    · intro j r id f hj hp
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.pend j r id f hj hp
    · intro j r hj
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.past j r hj
    · intro j r hj hd; subst hd; simp at hj
  | claims i hi =>
    refine ⟨g.le, g.tab, g.named, g.all, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro j r hj hp
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj
        exact g.cur j r hj (hp.imp_left fun h => absurd h.symm e)
    · intro j n names hj hd
      by_cases e : j = i
      · subst e; simp at hj; exact ⟨hj.1.symm, hj.2.symm⟩
      · rw [upd_other _ _ e] at hj; exact g.read j n names hj hd
    · intro p r hp hq; subst hq; simp at hp
    · intro j r id f hj hp
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.pend j r id f hj hp
    · intro j r hj
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.past j r hj
    · intro j r hj hd
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.order j r hj hd
  | recovers i n names s hi hd hr =>
    obtain ⟨rfl, rfl⟩ := g.read i n names hi hd
    have hs : s = w.hist w.n := by
      have := replays w g (w.n - w.upto) (by have := g.le; omega)
      have e : w.upto + (w.n - w.upto) = w.n := by have := g.le; omega
      rw [this, e] at hr; exact (Option.some.inj hr).symm
    subst hs
    refine ⟨Nat.le_refl _, rfl, g.named, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro k h1 h2; omega
    · intro j r hj hp
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact ⟨rfl, rfl, rfl⟩
      · rw [upd_other _ _ e] at hj; exact g.cur j r hj hp
    · intro j m nm hj hdj
      have e : j = i := by omega
      subst e; simp at hj
    · intro p r hp hq _
      by_cases e : p = i
      · omega
      · rw [upd_other _ _ e] at hp
        exact g.one p r hp hq (.inl ⟨_, _, by rw [hd]; exact hi⟩)
    · intro j r id f hj hp
      by_cases e : j = i
      · subst e; simp at hj; subst hj; simp at hp
      · rw [upd_other _ _ e] at hj; exact g.pend j r id f hj hp
    · intro j r hj
      by_cases e : j = i
      · subst e; simp at hj; subst hj; simp
      · rw [upd_other _ _ e] at hj; exact g.past j r hj
    · intro j r hj hdj
      have e : j = i := by omega
      subst e; simp at hj; subst hj; simp
  | saves i r id f hi hp hu =>
    have keep : ∀ j, w.used j → upd w.log id (some f) j = w.log j := by
      intro j hj; exact upd_other _ _ (fun e => hu (e ▸ hj))
    refine ⟨g.le, g.tab, ?_, g.all, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro k j hk
      obtain ⟨h1, h2, h3, f', h4, h5⟩ := g.named k j hk
      exact ⟨.inr h1, h2, h3, f', by rw [keep j h1]; exact h4, h5⟩
    · intro j r' hj hpj
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact g.cur j r hi hpj
      · rw [upd_other _ _ e] at hj; exact g.cur j r' hj hpj
    · intro j n names hj hd
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.read j n names hj hd
    · intro p r' hpr hq hd
      have hp' : ∃ r'', w.own p = .running r'' := by
        by_cases e : p = i
        · subst e; exact ⟨r, hi⟩
        · rw [upd_other _ _ e] at hpr; exact ⟨r', hpr⟩
      obtain ⟨r'', hr''⟩ := hp'
      refine g.one p r'' hr'' hq ?_
      by_cases e : w.db = i
      · exact .inr ⟨r, by rw [e]; exact hi⟩
      · rw [upd_other _ _ e] at hd; exact hd
    · intro j r' id' f' hj hp'
      by_cases e : j = i
      · subst e; simp at hj; subst hj; simp at hp'; obtain ⟨rfl, rfl⟩ := hp'; simp
      · rw [upd_other _ _ e] at hj
        obtain ⟨h1, h2⟩ := g.pend j r' id' f' hj hp'
        exact ⟨.inr h1, by rw [keep id' h1]; exact h2⟩
    · intro j r' hj
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact g.past j r hi
      · rw [upd_other _ _ e] at hj; exact g.past j r' hj
    · intro j r' hj hd
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact g.order j r hi hd
      · rw [upd_other _ _ e] at hj; exact g.order j r' hj hd
  | commits i r id k f hi hp hq hk =>
    obtain ⟨hn, hnames, hst⟩ := g.cur i r hi (.inl hq)
    obtain ⟨hused, hlog⟩ := g.pend i r id f hi hp
    have hle := g.le
    have old : ∀ m, m ≤ w.n → upd w.hist (r.n + 1) (f r.st) m = w.hist m := by
      intro m hm; exact upd_other _ _ (by omega)
    have only : ∀ j, j ≠ i → w.db = j → (∃ n names, w.own j = .claimed n names) ∨ (∃ r', w.own j = .running r') → False := by
      intro j hj hd h
      have := g.one i r hi hq (by rw [hd]; exact h)
      omega
    refine ⟨by simp only; omega, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · rw [old _ hle]; exact g.tab
    · intro m j hm
      unfold Wal.named at hm
      split at hm
      · next e =>
        subst e; cases hm
        refine ⟨hused, Nat.le_refl _, by omega, f, hlog, ?_⟩
        have : r.n + 1 - 1 = w.n := by omega
        rw [upd_same, this, old _ (Nat.le_refl _), hst]
      · split at hm
        · cases hm
        · rw [hnames] at hm
          obtain ⟨h1, h2, h3, f', h4, h5⟩ := g.named m j hm
          exact ⟨h1, by omega, h3, f', h4, by rw [old _ h2, old _ (by omega)]; exact h5⟩
    · intro m h1 h2
      unfold Wal.named
      split
      · simp
      · rw [ite_eq_right (by omega), hnames]; exact g.all m h1 (by omega)
    · intro j r' hj hpj
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact ⟨rfl, rfl, by simp⟩
      · rw [upd_other _ _ e] at hj
        rcases hpj with hpj | hpj
        · omega
        · exact (only j e hpj (.inr ⟨_, hj⟩)).elim
    · intro j n names hj hd
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact (only j e hd (.inl ⟨_, _, hj⟩)).elim
    · intro p r' hpr hpq hd
      have e : p = i := by omega
      subst e
      by_cases e : w.db = p
      · exact e.symm
      · rw [upd_other _ _ e] at hd; exact g.one p r hi hq hd
    · intro j r' id' f' hj hp'
      by_cases e : j = i
      · subst e; simp at hj; subst hj; simp at hp'
      · rw [upd_other _ _ e] at hj; exact g.pend j r' id' f' hj hp'
    · intro j r' hj
      by_cases e : j = i
      · subst e; simp at hj; subst hj
        obtain ⟨h1, -, h2⟩ := g.past j r hi
        refine ⟨Nat.le_refl _, by simp, fun p hp => ?_⟩
        obtain ⟨h3, h4⟩ := h2 p hp
        exact ⟨by simp only; omega, by rw [old _ (by omega)]; exact h4⟩
      · rw [upd_other _ _ e] at hj
        obtain ⟨h1, h0, h2⟩ := g.past j r' hj
        refine ⟨by omega, by rw [old _ h1]; exact h0, fun p hp => ?_⟩
        obtain ⟨h3, h4⟩ := h2 p hp
        exact ⟨h3, by rw [old _ (by omega)]; exact h4⟩
    · intro j r' hj hd
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact g.order j r hi hd
      · rw [upd_other _ _ e] at hj; exact g.order j r' hj hd
  | rolls i r hi =>
    have back : ∀ j r', upd w.own i (.running { r with rolled := r.rolled ++ [(r.n, r.st)] }) j = .running r' →
        ∃ r'', w.own j = .running r'' ∧ r''.n = r'.n ∧ r''.names = r'.names ∧ r''.st = r'.st ∧ r''.pending = r'.pending := by
      intro j r' hj
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact ⟨r, hi, rfl, rfl, rfl, rfl⟩
      · rw [upd_other _ _ e] at hj; exact ⟨r', hj, rfl, rfl, rfl, rfl⟩
    refine ⟨g.le, g.tab, g.named, g.all, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro j r' hj hp
      obtain ⟨r'', h, h1, h2, h3, -⟩ := back j r' hj
      rw [← h1, ← h2, ← h3]; exact g.cur j r'' h hp
    · intro j n names hj hd
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.read j n names hj hd
    · intro p r' hpr hq hd
      obtain ⟨r'', h, -⟩ := back p r' hpr
      refine g.one p r'' h hq ?_
      by_cases e : w.db = i
      · exact .inr ⟨r, by rw [e]; exact hi⟩
      · rw [upd_other _ _ e] at hd; exact hd
    · intro j r' id f hj hp
      obtain ⟨r'', h, -, -, -, h4⟩ := back j r' hj
      exact g.pend j r'' id f h (h4 ▸ hp)
    · intro j r' hj
      by_cases e : j = i
      · subst e; simp at hj; subst hj
        obtain ⟨h1, h0, h2⟩ := g.past j r hi
        refine ⟨h1, h0, fun p hp => ?_⟩
        simp at hp
        rcases hp with hp | rfl
        · exact h2 p hp
        · exact ⟨Nat.le_refl _, h0⟩
      · rw [upd_other _ _ e] at hj; exact g.past j r' hj
    · intro j r' hj hd
      by_cases e : j = i
      · subst e; simp at hj; subst hj
        obtain ⟨h1, h2⟩ := g.order j r hi hd
        have hn := (g.cur j r hi (.inr hd)).1
        have hp := (g.past j r hi).2.2
        have hle := g.le
        refine ⟨fun p hp' => ?_, ?_⟩
        · simp at hp'
          rcases hp' with hp' | rfl
          · exact h1 p hp'
          · simp only; omega
        · rw [List.pairwise_append]
          refine ⟨h2, by simp, fun a ha b hb => ?_⟩
          simp at hb; subst hb; exact (hp a ha).1
      · rw [upd_other _ _ e] at hj; exact g.order j r' hj hd
  | flushes i r k s rest hi hr hd =>
    obtain ⟨hn, hnames, hst⟩ := g.cur i r hi (.inr hd)
    obtain ⟨-, h0, hpast⟩ := g.past i r hi
    obtain ⟨ho, hsorted⟩ := g.order i r hi hd
    rw [hr] at hpast ho hsorted
    have hk := hpast (k, s) (by simp)
    have hu : w.upto ≤ k := ho (k, s) (by simp)
    simp only at hk
    refine ⟨by simp only; omega, hk.2, g.named, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro m h1 h2; exact g.all m (by omega) h2
    · intro j r' hj hp
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact ⟨hn, hnames, hst⟩
      · rw [upd_other _ _ e] at hj; exact g.cur j r' hj hp
    · intro j n names hj hdj
      by_cases e : j = i
      · subst e; simp at hj
      · rw [upd_other _ _ e] at hj; exact g.read j n names hj hdj
    · intro p r' hpr hq _
      by_cases e : p = i
      · omega
      · rw [upd_other _ _ e] at hpr
        exact g.one p r' hpr hq (.inr ⟨r, by rw [hd]; exact hi⟩)
    · intro j r' id f hj hp
      by_cases e : j = i
      · subst e; simp at hj; subst hj; exact g.pend j r id f hi hp
      · rw [upd_other _ _ e] at hj; exact g.pend j r' id f hj hp
    · intro j r' hj
      by_cases e : j = i
      · subst e; simp at hj; subst hj
        exact ⟨(g.past j r hi).1, h0, fun p hp => hpast p (List.mem_cons_of_mem _ hp)⟩
      · rw [upd_other _ _ e] at hj; exact g.past j r' hj
    · intro j r' hj hdj
      have e : j = i := by omega
      subst e; simp at hj; subst hj
      rw [List.pairwise_cons] at hsorted
      exact ⟨fun p hp => hsorted.1 p hp, hsorted.2⟩
  | cleans id hn hp =>
    refine ⟨g.le, g.tab, ?_, g.all, g.cur, g.read, g.one, ?_, g.past, g.order⟩
    all_goals simp only
    · intro k j hk
      obtain ⟨h1, h2, h3, f, h4, h5⟩ := g.named k j hk
      have : j ≠ id := fun e => hn k (e ▸ hk)
      exact ⟨h1, h2, h3, f, by rw [upd_other _ _ this]; exact h4, h5⟩
    · intro i r j f hi hj
      have : j ≠ id := fun e => hp i r f hi (e ▸ hj)
      rw [upd_other _ _ this]; exact g.pend i r j f hi hj
  | crashes i =>
    have back : ∀ j x, upd w.own i .out j = x → x ≠ .out → w.own j = x := by
      intro j x hj hx
      by_cases e : j = i
      · subst e; simp at hj; exact absurd hj.symm hx
      · rwa [upd_other _ _ e] at hj
    refine ⟨g.le, g.tab, g.named, g.all, ?_, ?_, ?_, ?_, ?_, ?_⟩
    all_goals simp only
    · intro j r hj hp; exact g.cur j r (back j _ hj (by simp)) hp
    · intro j n names hj hd; exact g.read j n names (back j _ hj (by simp)) hd
    · intro p r hp hq hd
      refine g.one p r (back p _ hp (by simp)) hq ?_
      rcases hd with ⟨n, names, h⟩ | ⟨r', h⟩
      · exact .inl ⟨n, names, back _ _ h (by simp)⟩
      · exact .inr ⟨r', back _ _ h (by simp)⟩
    · intro j r id f hj hp; exact g.pend j r id f (back j _ hj (by simp)) hp
    · intro j r hj; exact g.past j r (back j _ hj (by simp))
    · intro j r hj hd; exact g.order j r (back j _ hj (by simp)) hd

theorem good {s : S} {w : World S} (h : Reachable s w) : Good w := by
  induction h with
  | start => exact good_start s
  | next _ step ih => exact good_step ih step

/-- **Whoever takes over finds exactly what was committed last**, whatever happened before. No object that is needed is missing. -/
theorem takeover {s : S} {w : World S} (h : Reachable s w) :
    replay w.log w.names w.upto w.table (w.n - w.upto) = some (w.hist w.n) := by
  have g := good h
  have := replays w g (w.n - w.upto) (by have := g.le; omega)
  rwa [show w.upto + (w.n - w.upto) = w.n by have := g.le; omega] at this

/-- The tables only ever have a state that was committed. So have those who read them from outside (C-16). -/
theorem tables_are_committed {s : S} {w : World S} (h : Reachable s w) : w.upto ≤ w.n ∧ w.table = w.hist w.upto :=
  ⟨(good h).le, (good h).tab⟩

/-- Whoever can commit works with the state of the last commit. -/
theorem works_with_the_right_state {s : S} {w : World S} (h : Reachable s w) (i : Nat) (r : Run S)
    (hi : w.own i = .running r) (hp : w.prod = i) : r.st = w.hist w.n :=
  ((good h).cur i r hi (.inl hp)).2.2

/-- A commit is there forever: none is taken back, and none is changed. -/
theorem commits_stay {s : S} {w v : World S} (h : Reachable s w) (step : Step w v) :
    w.n ≤ v.n ∧ ∀ k, k ≤ w.n → v.hist k = w.hist k := by
  have g := good h
  cases step with
  | commits i r id k f hi hp hq hk =>
    have := (g.cur i r hi (.inl hq)).1
    exact ⟨by simp only; omega, fun m hm => upd_other _ _ (by omega)⟩
  | recovers i n names s hi hd hr => exact ⟨Nat.le_refl _, fun _ _ => rfl⟩
  | _ => exact ⟨Nat.le_refl _, fun _ _ => rfl⟩

/-- What happens while somebody reads. -/
inductive Later : World S → World S → Prop
  | now (w : World S) : Later w w
  | next {w v u : World S} : Later w v → Step v u → Later w u

theorem later_grows {s : S} {w v : World S} (h : Reachable s w) (l : Later w v) :
    Reachable s v ∧ w.upto ≤ v.upto ∧ w.n ≤ v.n ∧ ∀ k, k ≤ w.n → v.hist k = w.hist k := by
  induction l with
  | now => exact ⟨h, Nat.le_refl _, Nat.le_refl _, fun _ _ => rfl⟩
  | next _ step ih =>
    obtain ⟨h1, h2, h3, h4⟩ := ih
    obtain ⟨c1, c2⟩ := commits_stay h1 step
    refine ⟨.next h1 step, ?_, Nat.le_trans h3 c1, fun k hk => by rw [c2 k (Nat.le_trans hk h3)]; exact h4 k hk⟩
    have g := good h1
    cases step with
    | recovers i n names s hi hd hr =>
      have := (g.read i n names hi hd).1
      have := g.le
      simp only; omega
    | flushes i r k s rest hi hr hd =>
      have := (g.order i r hi hd).1 (k, s) (by rw [hr]; simp)
      simp only at this ⊢; omega
    | _ => exact h2

/-- **Whoever only reads sees what was committed** (C-19). It asks Kafka first, and gets the commit of `w`. The tables that it
opens are those of `v`, which is later. Objects that it needs are not deleted that fast. Then it finds each checkpoint from
the tables up to that commit. If the tables are newer than the commit, there is nothing left to do. -/
theorem reader {s : S} {w v : World S} (h : Reachable s w) (l : Later w v)
    (kept : ∀ k id, w.names k = some id → v.log id = w.log id) :
    v.table = v.hist v.upto ∧ v.upto ≤ v.n ∧
    ∀ d, v.upto + d ≤ w.n → replay v.log w.names v.upto v.table d = some (v.hist (v.upto + d)) := by
  obtain ⟨hv, hu, hn, hh⟩ := later_grows h l
  have g := good h
  refine ⟨(good hv).tab, (good hv).le, fun d => ?_⟩
  induction d with
  | zero => intro _; simp [replay, (good hv).tab]
  | succ d ih =>
    intro hd
    have before := ih (by omega)
    cases e : w.names (v.upto + d + 1) with
    | none => exact absurd e (g.all _ (by omega) (by omega))
    | some id =>
      obtain ⟨-, -, -, f, hf, hs⟩ := g.named _ _ e
      have e' : v.upto + (d + 1) = v.upto + d + 1 := by omega
      have h1 := hh (v.upto + d + 1) (by omega)
      have h2 := hh (v.upto + d) (by omega)
      simp only [replay, before, e, kept _ _ e, hf, Option.bind_some, Option.map_some, e', h1, hs, h2]
      simp

/-- Why it has to ask Kafka first. It has opened the tables when they had nothing. Then they got checkpoint 1, and the commit of
checkpoint 2 does not name that any more. -/
theorem tables_first_has_a_gap :
    let log : Nat → Option (Nat → Nat) := fun id => if id = 1 ∨ id = 2 then some (· + 1) else none
    replay log (fun k => if k = 2 then some 2 else none) 0 0 2 = none := rfl

/-- There is no dead end: anybody can take over at any time, and then works with what was committed. -/
theorem way_forward {s : S} {w : World S} (h : Reachable s w) (i : Nat) :
    ∃ v r, Reachable s v ∧ v.own i = .running r ∧ v.db = i ∧ v.prod = i ∧ v.n = w.n ∧ r.st = w.hist w.n := by
  have h1 := Reachable.next h (.opens w i)
  have h2 := Reachable.next h1 (.claims _ i (by simp))
  have h3 := Reachable.next h2 (.recovers _ i w.n w.names (w.hist w.n) (by simp) rfl (takeover h2))
  exact ⟨_, _, h3, by simp; rfl, rfl, rfl, rfl, rfl⟩

/-- Why a commit may only leave out what is in a table, and not what SlateDB has in memory. Checkpoint 1 was given to SlateDB,
the commit of checkpoint 2 does not name it any more, and then there is a crash. Nobody can take over. -/
theorem forgetting_early_loses_state :
    let add : Nat → Option (Nat → Nat) := fun id => if id = 1 ∨ id = 2 then some (· + 1) else none
    let after1 : Run Nat := ⟨1, named ⟨0, fun _ => none, 0, none, []⟩ 1 0, 1, none, [(1, 1)]⟩
    replay add (named after1 2 0) 0 0 2 = some 2 ∧ replay add (named after1 2 1) 0 0 2 = none := by
  constructor <;> rfl

/-- Why objects that a commit names must not be deleted, however old they are. -/
theorem deleting_what_is_named_loses_state (names : Nat → Option Nat) (log : Nat → Option (S → S)) (s : S) (id : Nat)
    (h : names 1 = some id) : replay (upd log id none) names 0 s 1 = none := by
  simp [replay, h]

end KStreams.Wal
