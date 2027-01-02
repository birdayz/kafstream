# Working on kafstream

- **Correctness first.** Nothing trumps it, not even performance or developer experience, which come right after
  it and side by side.
- **Specification first.** All design is in [docs/spec](docs/spec/README.md). Before you change behaviour or add
  something, write or change the rule there. Do not put design decisions only into code, commit messages or
  other documents. If something is not specified, propose a rule. Do not decide it silently in code.
- **Then the proof.** State machines and protocols get a Lean model and a proof of their invariants before they
  are built. See [12 Correctness](docs/spec/12-correctness.md), which lists them.
- **Then the test, then the code.** Spec, proof, test and code go into one commit.
- Code gets time, randomness, threads and connections only through the simulated world (rule V-10). Never call
  the clock or start a thread directly.
- **DST first.** Everything has to be testable and reproducible. `bruh review` checks that with the lens in
  `.bruh/review/dst.md`; read it before you write code that waits for something.
- `python3 dev/check-spec.py` and `cd proofs && lake build` have to pass.
- Changes of the processing path need `dev/bench.sh` before and after (rule P-1).
- **The core knows no destination.** Everything about Iceberg, Postgres or any other system stays in its own crate,
  which uses only the public sink API. If a connector needs more than that, stop and discuss it with the user
  first. It has to become something general that makes sense for any sink, not a special case or a way around the
  API.
- **Compose first (A-38).** Before adding a DSL operator, show how a user would build it from existing
  operators, `Processor` and `Stores`. If a building block is missing, prefer a reusable public API over
  a special case in the engine. Justify exceptions in the spec.
- Read the principles at the start of [02 API](docs/spec/02-api.md).
