#!/usr/bin/env python3
"""Throughput with 1 to 20 instances on machines of their own, with three brokers, on Hetzner Cloud.

    dev/bench-scale.py up       # creates the machines, costs about 2.50 EUR per hour
    dev/bench-scale.py setup    # starts Kafka and S3, and copies the binary
    dev/bench-scale.py gen      # writes the input
    dev/bench-scale.py run 1 4 20 [--rekey] [--every]
    dev/bench-scale.py grow     # starts with one instance, adds others while it runs, kills some, checks the result
    dev/bench-scale.py down     # deletes everything that has our label

Needs `hcloud` with a project, and in $WORK the file `orders.gz`: a release build of `orders` that runs on Ubuntu 24.04, for
example from a container with `rust:1-bookworm`. REPLICAS=1 is for what the application writes.
"""

import json
import os
import re
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

LABEL = "project=kstreams-scale"
NAME = "kstreams-scale"
WORK = Path(os.environ["WORK"])
LOCATION = os.environ.get("LOCATION", "hel1")
BROKER, STORE, APP = (os.environ.get(k, v) for k, v in [("BROKER", "ccx33"), ("STORE", "ccx33"), ("APP", "ccx13")])
APPS = int(os.environ.get("APPS", 20))
LOAD, LOADS = os.environ.get("LOAD", "ccx23"), int(os.environ.get("LOADS", 3))
INTERVAL = int(os.environ.get("INTERVAL", 1000))  # Between checkpoints, in milliseconds.
VERSION = os.environ.get("VERSION", "new")
PARTITIONS = 60  # The same for each of 1, 2, 3, 4, 5, 6, 10, 12, 15 and 20.
RECORDS = int(os.environ.get("RECORDS", 1_200_000_000))
CUSTOMERS = 1_000_000
REPLICAS = int(os.environ.get("REPLICAS", 3))  # Of what the application writes.
REDPANDA = "redpandadata/redpanda:v26.3.2"
S3 = "pgsty/silo:RELEASE.2026-09-03T13-18-01Z"
SSH = ["-i", str(WORK / "key"), "-o", "StrictHostKeyChecking=accept-new", "-o", f"UserKnownHostsFile={WORK}/known",
       "-o", "ConnectTimeout=20", "-o", "ServerAliveInterval=15", "-o", "LogLevel=ERROR",
       "-o", "ControlMaster=auto", "-o", "ControlPersist=600", "-o", "ControlPath=/tmp/kscale-%C"]


def sh(*args, check=True, **more):
    r = subprocess.run(args, capture_output=True, text=True, **more)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(args)[:300]}: {r.stderr[-800:]} {r.stdout[-300:]}")
    return r.stdout


def hcloud(*args):
    return sh("hcloud", *args)


def machines():
    all = json.loads(hcloud("server", "list", "-l", LABEL, "-o", "json"))
    ip = lambda s: (s["public_net"].get("ipv4") or {}).get("ip")
    return {s["name"].removeprefix(NAME + "-"): (ip(s), s["private_net"][0]["ip"]) for s in all if s["private_net"]}


class Cluster:
    def __init__(self, version="new"):
        self.version = version
        self.all = machines()
        self.brokers = sorted(n for n in self.all if n.startswith("broker"))
        self.apps = sorted((n for n in self.all if n.startswith("app")), key=lambda n: int(n.split("-")[1]))
        self.loads = sorted(n for n in self.all if n.startswith("load"))
        self.kafka = ",".join(f"{self.all[b][1]}:9092" for b in self.brokers)
        self.env = (f"KAFKA_BROKERS={self.kafka} KSTREAMS_STATE=s3://state AWS_ENDPOINT_URL=http://{self.all['store'][1]}:9000 "
                    "AWS_ALLOW_HTTP=true AWS_ACCESS_KEY_ID=kstreams AWS_SECRET_ACCESS_KEY=kstreams-secret AWS_REGION=us-east-1")

    def on(self, name, command, check=True, timeout=None):
        public, private = self.all[name]
        # Only a few machines have an address of their own, and the others are reached through one of those.
        jump = [] if public else ["-o", "ProxyCommand=" + " ".join(["ssh", *(a.replace("%", "%%") for a in SSH), "-W", "%h:%p", f"root@{self.all['store'][0]}"])]
        return sh("ssh", *SSH, *jump, f"root@{public or private}", command, check=check, timeout=timeout)

    def each(self, names, command, check=True):
        """`command` can depend on the name."""
        of = command if callable(command) else lambda _: command
        with ThreadPoolExecutor(32) as pool:
            return dict(zip(names, pool.map(lambda n: self.on(n, of(n), check), names)))

    def rpk(self, command, check=True):
        return self.on(self.brokers[0], f"docker exec rp rpk {command} -X brokers={self.kafka}", check)

    def committed(self, group):
        sums = {}
        for line in self.rpk(f"group describe {group}", check=False).splitlines():
            part = line.split()
            if len(part) > 3 and part[1].isdigit() and part[2].isdigit():
                topic = "moved" if part[0].endswith("-repartition") else part[0]
                sums[topic] = sums.get(topic, 0) + int(part[2])
        return sums

    def topic(self, name):
        self.rpk(f"topic create {name} -p {PARTITIONS} -r {3 if name == 'in' else REPLICAS}")

    def start(self, name, app, log, more, topic="in"):
        """An instance that goes on without us."""
        run = (f"env {self.env} ./orders-{self.version} --threads 2 run --topic {topic} --output {app}-out --app {app} --progress "
               f"--instance {name} {more} 2>&1")
        stamp = "awk '{ print systime(), $0; fflush() }'"
        self.on(name, f"cd /root; ulimit -n 1000000; (setsid nohup sh -c \"{run} | {stamp.replace('$', chr(92) + '$')} > {log}\" "
                      "> /dev/null 2>&1 &)")


SAMPLER = r'''
import time
def read():
    cpu = [int(x) for x in open("/proc/stat").readline().split()[1:]]
    net = [l.split() for l in open("/proc/net/dev") if l.split()[0] not in ("lo:",) and ":" in l and not l.split()[0].startswith(("docker", "veth"))]
    disk = [l.split() for l in open("/proc/diskstats") if l.split()[2] in ("sda", "nvme0n1", "vda")]
    return (time.time(), sum(cpu[:8]) - cpu[3] - cpu[4], sum(cpu[:8]), cpu[7], sum(int(n[1]) for n in net), sum(int(n[9]) for n in net),
            sum(int(d[5]) for d in disk) * 512, sum(int(d[9]) for d in disk) * 512)
a = read()
while True:
    time.sleep(5)
    b = read()
    s = b[0] - a[0]
    print(int(b[0]), round(100 * (b[1] - a[1]) / max(1, b[2] - a[2])), round(100 * (b[3] - a[3]) / max(1, b[2] - a[2])),
          *[round((y - x) / s / 1e6) for x, y in list(zip(a, b))[4:]], flush=True)
    a = b
'''

# The machines without an address of their own cannot reach a time server, so they follow the clock of `store`.
CLOCK_SERVER = r'''
import socket, struct, time
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(("0.0.0.0", 8123))
while True:
    _, a = s.recvfrom(16)
    s.sendto(struct.pack("d", time.time()), a)
'''
CLOCK = r'''
import socket, struct, sys, time
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(1)
while True:
    best = (1e9, 0)
    for _ in range(20):
        try:
            a = time.time(); s.sendto(b"?", (sys.argv[1], 8123)); t = struct.unpack("d", s.recv(16))[0]; b = time.time()
            best = min(best, (b - a, t - (a + b) / 2))
        except OSError:
            pass
    if best[0] < 0.01 and abs(best[1]) > 0.0002:
        time.clock_settime(time.CLOCK_REALTIME, time.time() + best[1])
    print(round(best[1] * 1000, 3), flush=True)
    time.sleep(5)
'''

DOCKER = """#cloud-config
package_update: true
packages: [docker.io]
runcmd:
  - sysctl -w fs.aio-max-nr=1048576
  - docker pull {image}
  - touch /root/ready
"""
PLAIN = """#cloud-config
runcmd:
  - sysctl -w net.core.rmem_max=8388608 net.core.wmem_max=8388608
  - touch /root/ready
"""


def up():
    if not (WORK / "key").exists():
        sh("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", NAME, "-f", str(WORK / "key"))
    have = lambda kind: json.loads(hcloud(kind, "list", "-l", LABEL, "-o", "json"))
    if not have("ssh-key"):
        hcloud("ssh-key", "create", "--name", NAME, "--public-key-from-file", str(WORK / "key.pub"), "--label", LABEL)
    if not have("network"):
        hcloud("network", "create", "--name", NAME, "--ip-range", "10.88.0.0/16", "--label", LABEL)
        hcloud("network", "add-subnet", NAME, "--type", "cloud", "--network-zone", "eu-central", "--ip-range", "10.88.0.0/16")
    if not have("firewall"):
        ours = sh("curl", "-s", "-4", "https://api.ipify.org").strip()
        rules = [{"direction": "in", "protocol": "tcp", "port": "22", "source_ips": [f"{ours}/32"]}]
        (WORK / "rules.json").write_text(json.dumps(rules))
        hcloud("firewall", "create", "--name", NAME, "--rules-file", str(WORK / "rules.json"), "--label", LABEL)
    if not have("placement-group"):
        hcloud("placement-group", "create", "--name", NAME, "--type", "spread", "--label", LABEL)
    wanted = {f"broker-{i}": (BROKER, DOCKER.format(image=REDPANDA)) for i in (1, 2, 3)}
    wanted["store"] = (STORE, DOCKER.format(image=S3))
    wanted |= {f"app-{i}": (APP, PLAIN) for i in range(1, APPS + 1)}
    wanted |= {f"load-{i}": (LOAD, PLAIN) for i in range(1, LOADS + 1)}
    there = machines()

    def create(item):
        name, (kind, init) = item
        if name in there:
            return
        file = WORK / f"init-{kind}-{name.split('-')[0]}"
        file.write_text(init)
        more = ["--placement-group", NAME] if name.startswith(("broker", "store")) else ["--without-ipv4", "--without-ipv6"]
        try:
            hcloud("server", "create", "--name", f"{NAME}-{name}", "--type", kind, "--image", "ubuntu-24.04", "--location", LOCATION,
                   "--ssh-key", NAME, "--network", NAME, "--firewall", NAME, "--label", LABEL, "--user-data-from-file", str(file), *more)
        except RuntimeError as e:
            return f"{name}: {e}"

    with ThreadPoolExecutor(4) as pool:
        problems = [p for p in pool.map(create, wanted.items()) if p]
    print("\n".join(p[-300:] for p in problems) or "all machines are there")


def setup():
    c = Cluster()
    print(len(c.all), "machines")
    for _ in range(60):
        ready = c.each(c.all, "cat /root/ready && echo yes", check=False)
        missing = [n for n, r in ready.items() if "yes" not in r]
        if not missing:
            break
        time.sleep(5)
    print("not ready:", missing)
    seeds = ",".join(f"{c.all[b][1]}:33145" for b in c.brokers)
    c.each(c.brokers, lambda b: (
        "docker rm -f rp 2>/dev/null; rm -rf /data; mkdir -p /data; chown 101:101 /data; "
        "docker run -d --name rp --net host --ulimit nofile=1048576:1048576 -v /data:/var/lib/redpanda/data "
        f"{REDPANDA} redpanda start --node-id {b.split('-')[1]} --smp 8 --memory 26G --reserve-memory 0M --default-log-level=warn "
        f"--kafka-addr {c.all[b][1]}:9092 --advertise-kafka-addr {c.all[b][1]}:9092 --rpc-addr {c.all[b][1]}:33145 "
        f"--advertise-rpc-addr {c.all[b][1]}:33145 --seeds {seeds}"))
    store = c.all["store"][1]
    c.on("store", "docker rm -f s3 2>/dev/null; rm -rf /data; mkdir -p /data; docker run -d --name s3 --net host -v /data:/data "
         f"-e MINIO_ROOT_USER=kstreams -e MINIO_ROOT_PASSWORD=kstreams-secret {S3} server /data --address {store}:9000")
    for v in ("old", "new"):
        sh("scp", *SSH, str(WORK / f"orders-{v}.gz"), f"root@{c.all['store'][0]}:/root/")
    c.on("store", f"systemctl stop files 2>/dev/null; systemd-run -q --unit=files -p WorkingDirectory=/root python3 -m http.server 8000 --bind {store}")
    time.sleep(10)
    for v in ("old", "new"):
        c.each([*c.apps, *c.loads, "store"], f"curl -sf http://{store}:8000/orders-{v}.gz | gunzip > orders-{v}; chmod +x orders-{v}; ./orders-{v} --help | head -1")
    c.on("store", "docker run --rm --net host -e AWS_ACCESS_KEY_ID=kstreams -e AWS_SECRET_ACCESS_KEY=kstreams-secret -e AWS_DEFAULT_REGION=us-east-1 "
         f"amazon/aws-cli --endpoint-url http://{store}:9000 s3 mb s3://state 2>&1 | tail -1", check=False)
    # A leader that moves costs a task a restart, and stops the generator.
    c.on("broker-1", "docker exec rp rpk cluster config set enable_leader_balancer false")
    c.each(c.all, lambda n: f"cat > sampler.py <<'E'\n{SAMPLER}\nE\nsystemctl stop load 2>/dev/null; systemd-run -q --unit=load -p StandardOutput=file:/root/load.txt python3 /root/sampler.py", check=False)
    c.on("store", f"cat > clock.py <<'E'\n{CLOCK_SERVER}\nE\nsystemctl stop clock 2>/dev/null; systemd-run -q --unit=clock python3 /root/clock.py")
    c.each([*c.apps, *c.loads], f"cat > clock.py <<'E'\n{CLOCK}\nE\nsystemctl stop clock 2>/dev/null; "
                                f"systemd-run -q --unit=clock -p StandardOutput=file:/root/clock.txt python3 /root/clock.py {store}")
    print(c.rpk("cluster info"))


def gen():
    c = Cluster()
    c.rpk(f"topic delete in", check=False)
    c.topic("in")
    share = RECORDS // len(c.apps)
    started = time.time()
    out = c.each(c.apps, lambda n: f"set -o pipefail; env {c.env} ./orders-new --threads 1 gen --topic in --records {share} --customers {CUSTOMERS} "
                                   f"--partitions {PARTITIONS} --first {(int(n.split('-')[1]) - 1) * share} | tail -1")
    print(f"{share * len(c.apps)} orders in {time.time() - started:.0f} s", out[c.apps[0]])


LINE = re.compile(r"^(\d+) +([\d.]+)s +(\d+) k/s")


def load(c, names, since, until):
    """Median of what the machines did: CPU in percent, stolen CPU, MB/s of network in and out, and of the disk."""
    rows = {n: [[int(x) for x in l.split()] for l in t.splitlines() if l[:1].isdigit()]
            for n, t in c.each(names, "tail -40 load.txt", check=False).items()}
    rows = [r for all in rows.values() for r in all if since <= r[0] <= until]
    return [round(statistics.mean(r[i] for r in rows)) for i in range(1, 7)] if rows else None


def run(counts, more, seconds=45):
    c = Cluster(VERSION)
    for n in counts:
        app = f"s{int(time.time())}"
        c.topic(f"{app}-out")
        if "--rekey" in more:
            c.topic(f"{app}-by-customer-repartition")
        names, log = c.apps[:n], f"{app}.log"
        with ThreadPoolExecutor(32) as pool:
            list(pool.map(lambda name: c.start(name, app, log, f"--seconds {seconds} --interval {INTERVAL} {more}"), names))
        begin = time.time()
        offsets = []
        for at in (20, seconds - 5):
            time.sleep(max(0, begin + at - time.time()))
            offsets.append((time.time(), c.committed(app)))
        time.sleep(max(0, begin + seconds + 12 - time.time()))
        logs = c.each(names, f"cat {log}")
        per_second = {}
        for name, text in logs.items():
            for line in text.splitlines():
                if m := LINE.match(line):
                    per_second.setdefault(int(m[1]), {})[name] = int(m[3])
        # From when all tasks have started until a part of the input is used up.
        since, until, done = begin + (15 if n <= 10 else 6), begin + seconds - 4, 0
        for t, v in sorted(per_second.items()):
            done += sum(v.values()) * 1000
            if done > 0.75 * RECORDS:
                until = min(until, t - 1)
                break
        sums = [sum(v.values()) for t, v in sorted(per_second.items()) if since <= t <= until and len(v) == n]
        single = [x for t, v in per_second.items() if since <= t <= until for x in v.values()]
        cpu = [float(m[1]) for t in logs.values() if (m := re.search(r"([\d.]+) ns per record,", t))]
        get = lambda what: [t.split(what, 1)[1].splitlines()[0].strip() for t in logs.values() if what in t][:1]
        result = {
            "instances": n, "version": VERSION, "interval": INTERVAL, "replicas": REPLICAS, "options": more, "seconds": round(until - since), "median_kps": statistics.median(sums), "min": min(sums), "max": max(sums),
            "per_instance": round(statistics.median(single)), "slowest_fastest": None, "ns_per_record": statistics.median(cpu) if cpu else None,
            # Millions per second of each topic, by what was committed.
            "committed": {t: round((offsets[1][1][t] - at) / (offsets[1][0] - offsets[0][0]) / 1e6, 2) for t, at in offsets[0][1].items()},
            "checkpoint": get("checkpoint         "), "restarts": [t.split("task restarts", 1)[1].split()[0] for t in logs.values() if "task restarts" in t],
            "brokers": load(c, c.brokers, since, until), "store": load(c, ["store"], since, until), "apps": load(c, names, since, until),
        }
        means = [statistics.mean(v[name] for t, v in per_second.items() if since <= t <= until and name in v) for name in names]
        result["slowest_fastest"] = [round(min(means)), round(max(means))]
        print(json.dumps(result), flush=True)
        with open(WORK / "results.jsonl", "a") as f:
            f.write(json.dumps(result) + "\n")
        (WORK / f"{app}-{n}.logs").write_text("\n".join(f"== {k}\n{v}" for k, v in logs.items()))
        c.rpk(f"topic delete {app}-out {app}-by-customer-repartition", check=False)
        time.sleep(5)


def grow():
    """One instance, then more and more, then five are killed, and the others finish. Each order has to count exactly once."""
    c = Cluster()
    app = f"g{int(time.time())}"
    c.topic(f"{app}-out")
    log, begin, events = f"{app}.log", time.time(), []

    def start(names):
        with ThreadPoolExecutor(32) as pool:
            list(pool.map(lambda n: c.start(n, app, log, f"--until-end --interval {INTERVAL}"), names))

    before = 0
    for count in (1, 2, 5, 10, 15, 20):
        start(c.apps[before:count])
        events.append((round(time.time() - begin), f"{count} instances"))
        before = count
        time.sleep(6)
    time.sleep(3)
    c.each(c.apps[15:], "pkill -9 -x orders-new", check=False)
    events.append((round(time.time() - begin), "5 killed"))
    while any(r.strip() != "0" for r in c.each(c.apps[:15], "pgrep -c -x orders-new", check=False).values()):
        time.sleep(2)
        assert time.time() - begin < 400, "it does not end"
    events.append((round(time.time() - begin), "all processed"))
    logs = c.each(c.apps, f"cat {log}")
    (WORK / f"{app}-grow.logs").write_text("\n".join(f"== {k}\n{v}" for k, v in logs.items()))
    per_second = {}
    for text in logs.values():
        for line in text.splitlines():
            if m := LINE.match(line):
                t = int(m[1]) - int(begin)
                per_second[t] = per_second.get(t, 0) + int(m[3])
    print(json.dumps({"events": events, "M per second": {t: round(v / 1000, 1) for t, v in sorted(per_second.items())}}), flush=True)
    for more in ("", "--early"):
        print(c.on("store", f"cd /root; env {c.env} ./orders-new check --output {app}-out --records {RECORDS} --customers {CUSTOMERS} {more} 2>&1 | tail -3"), flush=True)
    c.rpk(f"topic delete {app}-out", check=False)


def steady(counts, version, rate, seconds=70):
    """The same load for each instance, far below what it can do: how long until a result can be read?"""
    c = Cluster(version)
    for n in counts:
        app = f"l{int(time.time())}"
        c.topic(app)
        c.topic(f"{app}-out")
        total, begin = n * rate, time.time()
        each = total // len(c.loads)
        for i, name in enumerate(c.loads):
            c.on(name, f"cd /root; ulimit -n 1000000; (setsid nohup env {c.env} ./orders-new --threads 3 gen --topic {app} --rate {each} --tick 50 "
                       f"--records {each * seconds} --first {i * each * seconds} --customers {CUSTOMERS} --partitions {PARTITIONS} "
                       f"> gen.log 2>&1 &)")
        time.sleep(2)
        log = f"{app}.log"
        with ThreadPoolExecutor(32) as pool:
            list(pool.map(lambda name: c.start(name, app, log, f"--seconds {seconds - 5} --emit every --interval {INTERVAL}", topic=app), c.apps[:n]))
        time.sleep(22)
        since = time.time()
        with ThreadPoolExecutor(2) as pool:
            read = lambda more: c.on("store", f"cd /root; ulimit -n 1000000; env {c.env} ./orders-new --threads 4 latency --output {app}-out --seconds 30 {more}")
            early, committed = pool.map(read, ["--early", ""])
        until = time.time()
        time.sleep(max(0, begin + seconds + 14 - time.time()))
        logs = c.each(c.apps[:n], f"tail -14 {log}")
        cpu = [float(m[1]) for t in logs.values() if (m := re.search(r"([\d.]+) ns per record,", t))]
        done = sum(int(m[1]) for t in logs.values() if (m := re.search(r"input +(\d+) records", t)))
        writes = sum(int(m[1]) for t in logs.values() if (m := re.search(r"object storage +(\d+) writes", t)))
        result = {"steady": n, "version": version, "per_second": total, "interval": INTERVAL, "early": early.strip()[16:], "committed": committed.strip()[16:],
                  "processed": done, "ns_per_record": statistics.median(cpu), "s3_writes": writes,
                  "brokers": load(c, c.brokers, since, until), "apps": load(c, c.apps[:n], since, until)}
        print(json.dumps(result), flush=True)
        with open(WORK / "results2.jsonl", "a") as f:
            f.write(json.dumps(result) + "\n")
        c.rpk(f"topic delete {app} {app}-out", check=False)
        time.sleep(5)


def down():
    for kind in ("server", "placement-group", "firewall", "network", "ssh-key"):
        for x in json.loads(hcloud(kind, "list", "-l", LABEL, "-o", "json")):
            assert x["name"].startswith(NAME), x["name"]
            for _ in range(10):
                try:
                    hcloud(kind, "delete", str(x["id"]))
                    break
                except RuntimeError as e:
                    problem = e
                    time.sleep(3)
            else:
                print("NOT DELETED", kind, x["name"], problem)
    print("left:", [x["name"] for k in ("server", "network", "firewall", "placement-group", "ssh-key")
                    for x in json.loads(hcloud(k, "list", "-l", LABEL, "-o", "json"))])


if __name__ == "__main__":
    command, rest = sys.argv[1], sys.argv[2:]
    if command == "steady":
        steady([int(x) for x in rest], VERSION, int(os.environ.get("RATE", 200_000)))
    elif command == "run":
        run([int(x) for x in rest if x.isdigit()], " ".join("--emit every" if x == "--every" else x for x in rest if not x.isdigit()))
    else:
        {"up": up, "setup": setup, "gen": gen, "grow": grow, "down": down}[command]()
