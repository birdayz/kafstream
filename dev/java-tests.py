#!/usr/bin/env python3
"""Compares our tests with those of the Java client (K-19).

Each test of the Java client is ported, skipped for a reason, or open. A test of ours names what it comes from in a
comment: `/// Java: RecordHeadersTest.testAdd`, several of them with commas. The files in `skipped` have a pattern and a
reason in each line: `FileRecordsTest.* | the files of a broker`. Wildcards apply only to the original
4.1.1 inventory. Give new skips an exact name and a reason.

    dev/java-tests.py                     how many there are of each kind, and what is wrong
    dev/java-tests.py --open [pattern]    names those that are open
    dev/java-tests.py --check             checks the list against the source from dev/java-client.sh
    dev/java-tests.py --update <kafka>    reads the list again from a checkout of Apache Kafka
"""

import re
import sys
from collections import Counter
from fnmatch import fnmatchcase
from pathlib import Path

root = Path(__file__).resolve().parent.parent
here = root / "crates/kafka-client/tests/java"
listed = here / "tests.txt"
# Original ports cite this release. A removed test is provenance, not current coverage.
original = set((here / "tests-4.1.1.txt").read_text().split())

if sys.argv[1:2] == ["--update"] and len(sys.argv) != 3:
    sys.exit("usage: dev/java-tests.py --update <kafka>")

if len(sys.argv) > 1 and sys.argv[1] in ("--check", "--update"):
    checking = sys.argv[1] == "--check"
    version = (root / "dev/java-version").read_text().strip()
    checkout = root / f".reference/kafka-{version}" if checking else Path(sys.argv[2])
    base = checkout / "clients/src/test/java/org/apache/kafka"
    if not base.is_dir():
        sys.exit(f"No Java tests in {checkout}. Run dev/java-client.sh first.")
    names = set()
    for path in sorted(base.glob("**/*Test.java")):
        marked = False
        for line in path.read_text().splitlines():
            if re.match(r"\s*@(Test|ParameterizedTest|RepeatedTest|ClusterTest|ClusterTests)\b", line):
                marked = True
            if marked and (m := re.search(r"\bvoid (\w+)\(", line)):
                names.add(f"{path.stem}.{m.group(1)}")
                marked = False
    inventory = "".join(f"{n}\n" for n in sorted(names))
    if not inventory:
        sys.exit(f"No Java tests found in {base}")
    if checking:
        if inventory != listed.read_text():
            sys.exit(f"Java test list differs. Check the release, then run dev/java-tests.py --update {checkout}")
    else:
        listed.write_text(inventory)

names = listed.read_text().split()
known, problems = set(names), []
ported = set()
for path in root.glob("crates/kafka-*/**/*.rs"):
    for line in path.read_text().splitlines():
        if m := re.match(r"\s*//[/!]? Java: (.*)", line):
            for name in re.split(r",\s*", m.group(1).strip().rstrip(".,")):
                if name not in known and name not in original:
                    problems.append(f"{path.relative_to(root)}: there is no {name}")
                ported.add(name)

reasons = {}
lines = [
    (f"{path.name}:{n}", line)
    for path in sorted(here.glob("skipped/*.txt"))
    for n, line in enumerate(path.read_text().splitlines(), 1)
]
for place, line in lines:
    if not line.strip() or line.startswith("#"):
        continue
    pattern, _, reason = (part.strip() for part in line.partition("|"))
    # Historical category skips must not silently dispose of new upstream tests.
    wildcard = any(c in pattern for c in "*?[")
    candidates = original & known if wildcard else known
    found = sorted(name for name in candidates if fnmatchcase(name, pattern))
    if not reason:
        problems.append(f"{place}: no reason")
    if not found:
        problems.append(f"{place}: nothing is called {pattern}")
    if both := [name for name in found if name in ported and not wildcard]:
        problems.append(f"{place}: {both[0]} is ported")
    reasons.update((name, reason) for name in found)

open_ = [n for n in names if n not in ported and n not in reasons]
if sys.argv[1:2] == ["--open"]:
    pattern = sys.argv[2] if len(sys.argv) > 2 else "*"
    print("\n".join(n for n in open_ if fnmatchcase(n, pattern)))
else:
    count = len(ported & known)
    print(f"{len(names)} tests in Java: {count} ported, {len(set(reasons) - ported)} skipped, {len(open_)} open")
    print(f"{len(ported - known)} historical port names no longer present; excluded from coverage")
    for name, n in Counter(n.split(".")[0] for n in open_).most_common(None if "-v" in sys.argv else 15):
        print(f"{n:5} {name}")
print("\n".join(problems), end="\n" if problems else "")
sys.exit(bool(problems))
