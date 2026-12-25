# Working on kstreams-rs

- **Specification first.** All design is in [docs/spec](docs/spec/README.md). Before you change behaviour or add
  something, write or change the rule there, then the test, then the code. All three go into one commit. Do not
  put design decisions only into code, commit messages or other documents.
- If something is not specified, ask or propose a rule. Do not decide it silently in code.
- `python3 dev/check-spec.py` has to pass.
- Changes of the checkpoint protocol also need the Lean model in `proofs/`, before the code.
- Changes of the processing path need `dev/bench.sh` before and after (rule P-1).
- Developer experience is a goal in itself. Read the principles at the start of [02 API](docs/spec/02-api.md).
