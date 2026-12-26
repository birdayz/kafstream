#!/usr/bin/env python3
"""Checks docs/spec: IDs are unique, references exist, and rules that are done name an existing test or proof."""

import re
import sys
from collections import Counter
from pathlib import Path

root = Path(__file__).resolve().parent.parent
files = {}
for pattern in ("crates/**/*.rs", "proofs/KStreams/*.lean", "crates/**/LICENSE*"):
    for path in root.glob(pattern):
        files.setdefault(path.name, []).append(path.read_text())

axioms = files["Check.lean"][0]
problems, status = [], Counter()
rules, used, untested = {}, [], []
for path in sorted((root / "docs/spec").glob("*.md")):
    text = path.read_text()
    used += [(path.name, i) for i in re.findall(r"\b([A-Z]-\d+)\b", text)]
    for block in re.split(r"\n(?=\*\*[A-Z]-\d+\*\*|#+ )", text):
        rule = re.match(r"\*\*([A-Z]-\d+)\*\* \((\w+)\)", block)
        if not rule:
            if re.match(r"\*\*[A-Z]-\d+\*\*", block):
                problems.append(f"{path.name}: no status: {block[:40]}")
            continue
        name, state = rule.groups()
        if name in rules:
            problems.append(f"{path.name}: {name} is used twice")
        rules[name] = state
        status[state] += 1
        if state not in ("done", "unproven", "building", "planned", "shelved", "open"):
            problems.append(f"{path.name}: {name} has the unknown status {state}")
        checked = re.findall(r"(?:Checked|Proven) by ([^\n]*(?:\n(?!\n)[^\n]*)*)", block)
        names = re.findall(r"`([^`]+)`", " ".join(checked))
        if state in ("done", "unproven") and not names:
            if "\nNo test: " in block:
                untested.append(name)
            else:
                problems.append(f"{path.name}: {name} is done, but nothing checks it")
        for ref in names:
            file, _, item = ref.partition("::")
            found = files.get(file, [])
            defines = re.compile(rf"\b(?:fn|theorem) {re.escape(item)}\b")
            if not found or item and not any(defines.search(t) for t in found):
                problems.append(f"{path.name}: {name} names {ref}, which does not exist")
            elif file.endswith(".lean") and not re.search(rf"print axioms \S*\b{re.escape(item)}\b", axioms):
                problems.append(f"{path.name}: {name} names {ref}, which is not in Check.lean")
problems += [f"{file}: {name} does not exist" for file, name in used if name not in rules]

print(", ".join(f"{n} {s}" for s, n in status.most_common()), "rules")
print("done without a test:", ", ".join(untested) or "none")
print("\n".join(problems))
sys.exit(bool(problems))
