/-!
# The encoding of keys (A-6)

A key with several parts is their encodings, one after the other. The database compares bytes. So for each part: if one
value is smaller than another, its bytes are smaller, whatever comes behind both. Bytes are natural numbers here.
-/

namespace KStreams.Keys

/-- How the database compares. -/
def less : List Nat → List Nat → Prop
  | _, [] => False
  | [], _ :: _ => True
  | a :: as, b :: bs => a < b ∨ a = b ∧ less as bs

theorem less_irrefl : ∀ l, ¬ less l l
  | [] => id
  | a :: l => by rintro (h | h); exact Nat.lt_irrefl a h; exact less_irrefl l h.2

theorem less_total : ∀ a b, less a b ∨ a = b ∨ less b a
  | [], [] => .inr (.inl rfl)
  | [], _ :: _ => .inl trivial
  | _ :: _, [] => .inr (.inr trivial)
  | a :: as, b :: bs => by
    rcases Nat.lt_trichotomy a b with h | rfl | h
    · exact .inl (.inl h)
    · rcases less_total as bs with h | rfl | h
      · exact .inl (.inr ⟨rfl, h⟩)
      · exact .inr (.inl rfl)
      · exact .inr (.inr (.inr ⟨rfl, h⟩))
    · exact .inr (.inr (.inl h))

theorem less_append (l : List Nat) {a b : List Nat} (h : less a b) : less (l ++ a) (l ++ b) := by
  induction l with
  | nil => exact h
  | cons x l ih => exact .inr ⟨rfl, ih⟩

/-- What an encoding of a part has to do. -/
def Keeps {A : Type} (lt : A → A → Prop) (enc : A → List Nat) : Prop :=
  ∀ a b, lt a b → ∀ x y, less (enc a ++ x) (enc b ++ y)

/-! ## Strings

They end with `0 1`, and a zero in them becomes `0 255`. -/

def escape : List Nat → List Nat
  | [] => [0, 1]
  | 0 :: l => 0 :: 255 :: escape l
  | (n + 1) :: l => (n + 1) :: escape l

theorem strings : Keeps less escape := by
  intro a
  induction a with
  | nil =>
    intro b h x y
    match b, h with
    | 0 :: l, _ => exact .inr ⟨rfl, .inl (by decide)⟩
    | (n + 1) :: l, _ => exact .inl (Nat.succ_pos n)
  | cons c l ih =>
    intro b h x y
    cases b with
    | nil => exact h.elim
    | cons d m =>
      rcases h with h | ⟨rfl, h⟩
      · match c, d, h with
        | 0, d + 1, _ => exact .inl (Nat.succ_pos d)
        | c + 1, d + 1, h => exact .inl h
      · cases c with
        | zero => exact .inr ⟨rfl, .inr ⟨rfl, ih m h x y⟩⟩
        | succ c => exact .inr ⟨rfl, ih m h x y⟩

/-! ## Numbers

`n` bytes, the highest one first. Negative numbers are moved up by half of the range before that. -/

def bytes : Nat → Nat → List Nat
  | 0, _ => []
  | n + 1, v => v / 256 ^ n :: bytes n (v % 256 ^ n)

theorem numbers (n : Nat) : Keeps (fun a b => a < b ∧ b < 256 ^ n) (bytes n) := by
  induction n with
  | zero => intro a b h; simp only [Nat.pow_zero] at h; omega
  | succ n ih =>
    intro a b h x y
    have hp : 0 < 256 ^ n := Nat.pow_pos (by decide)
    show less (a / 256 ^ n :: _) (b / 256 ^ n :: _)
    rcases Nat.lt_or_eq_of_le (Nat.div_le_div_right (c := 256 ^ n) (Nat.le_of_lt h.1)) with h1 | h1
    · exact .inl h1
    · refine .inr ⟨h1, ih _ _ ⟨?_, Nat.mod_lt _ hp⟩ x y⟩
      have ha := Nat.div_add_mod a (256 ^ n)
      have hb := Nat.div_add_mod b (256 ^ n)
      rw [h1] at ha
      omega

/-- With a sign: half of the range is added first. -/
theorem signed_numbers (n half : Nat) (h : 2 * half = 256 ^ n) :
    Keeps (fun a b : Int => -half ≤ a ∧ a < b ∧ b < half) (fun v => bytes n (v + half).toNat) := by
  intro a b hab x y
  exact numbers n _ _ ⟨by omega, by omega⟩ x y

/-! ## Several parts -/

/-- By the first one, and then by the second one. -/
theorem pairs {A B : Type} {lt : A → A → Prop} {lt' : B → B → Prop} {f : A → List Nat} {g : B → List Nat}
    (hf : Keeps lt f) (hg : Keeps lt' g) :
    Keeps (fun a b : A × B => lt a.1 b.1 ∨ a.1 = b.1 ∧ lt' a.2 b.2) fun a => f a.1 ++ g a.2 := by
  rintro ⟨a, a'⟩ ⟨b, b'⟩ (h | ⟨h1, h2⟩) x y
  · simp only [List.append_assoc]
    exact hf a b h _ _
  · simp only at h1 h2
    subst h1
    simp only [List.append_assoc]
    exact less_append _ (hg a' b' h2 x y)

/-- **The order of the bytes is that of the keys**, in both directions. -/
theorem same_order {A : Type} {lt : A → A → Prop} {enc : A → List Nat} (h : Keeps lt enc)
    (total : ∀ a b, lt a b ∨ a = b ∨ lt b a) (asymm : ∀ l m, less l m → ¬ less m l) (a b : A) :
    less (enc a) (enc b) ↔ lt a b := by
  have bare : ∀ a b, lt a b → less (enc a) (enc b) := fun a b hab => by simpa using h a b hab [] []
  refine ⟨fun hl => ?_, bare a b⟩
  rcases total a b with h1 | rfl | h1
  · exact h1
  · exact absurd hl (less_irrefl _)
  · exact absurd hl (asymm _ _ (bare b a h1))

theorem less_asymm : ∀ l m, less l m → ¬ less m l
  | [], [], h => h.elim
  | [], _ :: _, _ => id
  | _ :: _, [], h => h.elim
  | a :: l, b :: m, h => by
    rintro (h' | ⟨h1, h'⟩)
    · rcases h with h | ⟨h, _⟩ <;> omega
    · rcases h with h | ⟨_, h⟩
      · omega
      · exact less_asymm l m h h'

/-- **Different keys have different encodings**, and where one ends does not depend on what comes next: no key is the
beginning of another one with something behind it. -/
theorem different {A : Type} {lt : A → A → Prop} {enc : A → List Nat} (h : Keeps lt enc)
    (total : ∀ a b, lt a b ∨ a = b ∨ lt b a) {a b : A} {x y : List Nat} (same : enc a ++ x = enc b ++ y) :
    a = b := by
  rcases total a b with h1 | h1 | h1
  · have := h a b h1 x y; rw [same] at this; exact absurd this (less_irrefl _)
  · exact h1
  · have := h b a h1 y x; rw [same] at this; exact absurd this (less_irrefl _)

end KStreams.Keys
