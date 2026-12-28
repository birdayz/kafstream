#!/usr/bin/env python3
"""Memory and CPU that change while an application runs, in a real Kubernetes (docs/spec/19-elasticity.md).

    ORDERS=/path/to/orders dev/test-k8s.py [--seconds 300] [--seed 1] [--keep]

Starts k3s in a container, with Kafka, S3 and the application `orders` in it. While orders come in, sometimes ten times as
many as usual, pods come and go, are killed, get more or less memory and CPU, and something else in them needs memory. In
the end, every order has to count exactly once, and Linux must not have killed anybody because of its memory.

`ORDERS` is a release build that runs on Debian 12. Needs docker, 12 GB of memory, and a few GB of disk.
"""

import argparse
import json
import os
import random
import re
import subprocess
import sys
import threading
import time

K3S = "rancher/k3s:v1.35.0-k3s1"
REDPANDA = "redpandadata/redpanda:v26.3.2"
S3 = "pgsty/silo:RELEASE.2026-09-03T13-18-01Z"
APP = "kstreams-orders:test"
NAME = "kstreams-k8s"
CUSTOMERS, PARTITIONS = 6_000_000, 24

args = argparse.ArgumentParser()
args.add_argument("--seconds", type=int, default=300)
args.add_argument("--seed", type=int, default=1)
args.add_argument("--rate", type=int, default=40_000)
args.add_argument("--keep", action="store_true", help="leave the cluster behind")
args = args.parse_args()
dice = random.Random(args.seed)
begin = time.time()


def sh(*command, check=True, text=None, timeout=600):
    r = subprocess.run(command, capture_output=True, text=True, input=text, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(command)[:300]}: {r.stderr[-1500:]} {r.stdout[-500:]}")
    return r.stdout


def k(*command, **more):
    return sh("docker", "exec", "-i", NAME, "kubectl", *command, **more)


def say(*what):
    print(f"{time.time() - begin:6.0f}s", *what, flush=True)


def until(what, seconds, check):
    end = time.time() + seconds
    while not (r := check()):
        assert time.time() < end, f"{what}: not after {seconds} s"
        time.sleep(1)
    return r


SERVICES = f"""
apiVersion: v1
kind: Service
metadata: {{ name: kafka }}
spec: {{ clusterIP: None, selector: {{ app: kafka }}, ports: [{{ port: 9092 }}] }}
---
apiVersion: v1
kind: Service
metadata: {{ name: s3 }}
spec: {{ selector: {{ app: s3 }}, ports: [{{ port: 9000 }}] }}
---
apiVersion: v1
kind: Pod
metadata: {{ name: kafka, labels: {{ app: kafka }} }}
spec:
  containers:
  - name: kafka
    image: {REDPANDA}
    imagePullPolicy: Never
    args: [redpanda, start, --mode=dev-container, --smp=3, --memory=3G, --default-log-level=warn, "--kafka-addr=0.0.0.0:9092", "--advertise-kafka-addr=kafka:9092"]
    readinessProbe: {{ tcpSocket: {{ port: 9092 }}, periodSeconds: 1 }}
---
apiVersion: v1
kind: Pod
metadata: {{ name: s3, labels: {{ app: s3 }} }}
spec:
  containers:
  - name: s3
    image: {S3}
    imagePullPolicy: Never
    args: [server, /data]
    env: [{{ name: MINIO_ROOT_USER, value: kstreams }}, {{ name: MINIO_ROOT_PASSWORD, value: kstreams-secret }}]
    readinessProbe: {{ tcpSocket: {{ port: 9000 }}, periodSeconds: 1 }}
"""

ENV = """
    - { name: KAFKA_BROKERS, value: "kafka:9092" }
    - { name: KSTREAMS_STATE, value: "s3://state" }
    - { name: AWS_ENDPOINT_URL, value: "http://s3:9000" }
    - { name: AWS_ALLOW_HTTP, value: "true" }
    - { name: AWS_ACCESS_KEY_ID, value: kstreams }
    - { name: AWS_SECRET_ACCESS_KEY, value: kstreams-secret }
    - { name: AWS_REGION, value: us-east-1 }
    - { name: RUST_LOG, value: "kstreams=info" }
"""


def indent(text, by):
    return "\n".join(" " * by + line for line in text.splitlines())


TOOLS = f"""
apiVersion: v1
kind: Pod
metadata: {{ name: tools }}
spec:
  containers:
  - name: tools
    image: {APP}
    imagePullPolicy: Never
    command: [sleep, infinity]
    env:{ENV}
"""

APPLICATION = f"""
apiVersion: apps/v1
kind: Deployment
metadata: {{ name: app }}
spec:
  replicas: 2
  selector: {{ matchLabels: {{ app: app }} }}
  template:
    metadata: {{ labels: {{ app: app }} }}
    spec:
      terminationGracePeriodSeconds: 30
      containers:
      - name: app
        image: {APP}
        imagePullPolicy: Never
        command: [/orders, --threads, "8", run, --topic, in, --output, out, --app, a, --emit, every, --interval, "500", --progress]
        resources: {{ requests: {{ memory: 128Mi, cpu: 100m }}, limits: {{ memory: 512Mi, cpu: "1" }} }}
        volumeMounts: [{{ name: podinfo, mountPath: /etc/podinfo }}]
        env:{indent(ENV, 4)}
      volumes:
      - name: podinfo
        downwardAPI:
          items: [{{ path: memory, resourceFieldRef: {{ containerName: app, resource: limits.memory }} }}]
"""


def up():
    sh("docker", "rm", "-f", "-v", NAME, check=False)
    sh("docker", "build", "-q", "-t", APP, "-f", "-", os.path.dirname(os.path.abspath(os.environ["ORDERS"])),
       text=f"FROM debian:12-slim\nCOPY {os.path.basename(os.environ['ORDERS'])} /orders\n")
    sh("docker", "run", "-d", "--name", NAME, "--privileged", K3S, "server", "--disable", "traefik,metrics-server,servicelb",
       # A disk that is almost full is no reason to throw everybody out.
       "--kubelet-arg=eviction-hard=nodefs.available<1%,imagefs.available<1%,memory.available<100Mi",
       "--kubelet-arg=image-gc-high-threshold=100")
    until("k3s", 120, lambda: k("get", "sa", "default", check=False))
    for image in (REDPANDA, S3, APP):
        sh("sh", "-c", f"docker image inspect {image} > /dev/null 2>&1 || docker pull -q {image}; "
                       f"docker save {image} | docker exec -i {NAME} ctr -n k8s.io images import -")
    k("apply", "-f", "-", text=SERVICES + "\n---\n" + TOOLS)
    k("wait", "--for=condition=Ready", "pod/kafka", "pod/s3", "pod/tools", "--timeout=120s")
    k("exec", "s3", "--", "sh", "-c", "mc alias set s http://127.0.0.1:9000 kstreams kstreams-secret && mc mb s/state")
    say("Kubernetes, Kafka and S3 are there")


def pods():
    """Those that are running and nobody has asked to stop."""
    all = json.loads(k("get", "pods", "-l", "app=app", "-o", "json"))["items"]
    ready = lambda p: any(c.get("ready") for c in p["status"].get("containerStatuses", []))
    return [p for p in all if ready(p) and "deletionTimestamp" not in p["metadata"]]


seen, killed = {}, []
samples = []


def look():
    """What each pod has and uses, and whether Linux had to kill somebody."""
    now = {}
    for p in pods():
        name, c = p["metadata"]["name"], p["status"]["containerStatuses"][0]
        text = k("exec", name, "--", "sh", "-c", "cd /sys/fs/cgroup; cat memory.max memory.current cpu.max; grep -E '^(oom_kill|max) ' memory.events; "
                 "grep -E '^(anon) ' memory.stat; cat /etc/podinfo/memory", check=False).split()
        if len(text) < 11:
            continue
        oom = int(text[text.index("oom_kill") + 1])
        if oom > seen.get(name, 0) or c["restartCount"] > 0:
            seen[name] = max(oom, 1)
            if name not in killed:
                killed.append(name)
                say("KILLED", name, "events", oom, "restarts", c["restartCount"], c.get("lastState"))
        last = k("logs", name, "--tail=30", check=False).splitlines()
        room = next((l for l in reversed(last) if " k/s " in l), "")
        now[name] = {"limit": int(text[0]) >> 20, "used": int(text[text.index("anon") + 1]) >> 20, "wish": int(text[-1]) >> 20,
                     "cpu": text[2], "line": re.sub(r"checkpoint p50", "cp", room.strip())}
    samples.append((time.time() - begin, now))
    return now


def resize(name, memory=None, cpu=None):
    limits = {**({"memory": f"{memory}Mi"} if memory else {}), **({"cpu": str(cpu)} if cpu else {})}
    patch = {"spec": {"containers": [{"name": "app", "resources": {"limits": limits}}]}}
    k("patch", "pod", name, "--subresource", "resize", "-p", json.dumps(patch), check=False)


written, writers = 0, []


def write(rate, seconds):
    """Orders with the next numbers."""
    global written
    first, count = written, rate * seconds
    written += count
    command = ["docker", "exec", NAME, "kubectl", "exec", "tools", "--", "/orders", "--threads", "2", "gen", "--topic", "in", "--rate", str(rate), "--tick", "50",
               "--records", str(count), "--first", str(first), "--customers", str(CUSTOMERS), "--partitions", str(PARTITIONS)]
    writers.append(subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True))


def chaos():
    size = 512
    end = time.time() + args.seconds
    while time.time() < end:
        time.sleep(dice.uniform(2, 12))
        now = pods()
        names = [p["metadata"]["name"] for p in now]
        what = dice.choice(["scale", "kill", "memory", "memory", "memory", "cpu", "burst", "hungry", "hungry"])
        if not names:
            continue
        one = dice.choice(names)
        if what == "scale":
            n = dice.randint(1, 5)
            say("scale to", n)
            k("scale", "deployment/app", f"--replicas={n}")
        elif what == "kill":
            say("kill", one)
            k("delete", "pod", one, "--grace-period=0", "--force", check=False)
        elif what == "memory":
            size = dice.choice([384, 512, 768, 1024, 1536])
            for name in names:
                resize(name, memory=size)
            say("all pods get", size, "MiB")
        elif what == "cpu":
            cpu = dice.choice([0.5, 1, 2, 3])
            for name in names:
                resize(name, cpu=cpu)
            say("all pods get", cpu, "CPUs")
        elif what == "burst":
            say("ten times as many orders for 5 s")
            write(args.rate * 9, 5)
        elif what == "hungry":
            # In the same container, but not in our process. Less than the reserve at once: more than that nobody could survive.
            limit = next((v["limit"] for n, v in look().items() if n == one), 384)
            some = int(min(1024, max(100, limit / 5)) * 0.4)
            say("something else in", one, "needs", some, "MiB")
            k("exec", one, "--", "sh", "-c", f"(head -c {some}M /dev/zero; sleep 8) | tail -c {some}M > /dev/null &", check=False)
        if dice.random() < 0.5:
            for name, v in look().items():
                say("    ", name[-5:], v["used"], "of", v["limit"], "MiB, wish", v["wish"], "|", v["line"])


def main():
    up()
    write(200_000, 60)  # So that there is more state than memory.
    time.sleep(5)
    k("apply", "-f", "-", text=APPLICATION)
    k("wait", "--for=condition=Available", "deployment/app", "--timeout=60s")
    write(args.rate, args.seconds + 90)
    time.sleep(40)
    say("it runs")
    chaos()
    say("no more faults")
    for w in writers:
        assert w.wait() == 0, w.stderr.read()
    # A smaller limit has to come without a restart, also while the memory is in use.
    k("scale", "deployment/app", "--replicas=3")
    until("three pods", 60, lambda: len(pods()) == 3)
    for size in (1536, 512):
        for p in pods():
            resize(p["metadata"]["name"], memory=size, cpu=2)
        start = time.time()
        until(f"{size} MiB", 240, lambda: (now := look()) and all(v["limit"] == size for v in now.values()))
        say(f"all have {size} MiB after {time.time() - start:.0f} s")
        write(200_000, 15)
        time.sleep(25)
        for name, v in look().items():
            say("    ", name[-5:], v["used"], "of", v["limit"], "MiB |", v["line"])
    for w in writers:
        assert w.wait() == 0, w.stderr.read()
    say("waits until all of", written, "orders are processed")
    k("exec", "tools", "--", "/orders", "run", "--topic", "in", "--output", "out", "--app", "a", "--emit", "every", "--until-end", timeout=1200)
    look()
    k("scale", "deployment/app", "--replicas=0")
    print(k("exec", "tools", "--", "/orders", "check", "--topic", "in", "--output", "out", "--records", str(written), "--customers", str(CUSTOMERS), "--every-change", timeout=1200))
    most = max((v["used"] / v["limit"], n) for _, now in samples for n, v in now.items())
    say(f"at most {most[0]:.0%} of a limit was in use")
    assert not killed, f"Linux has killed {killed}"
    say("nobody was killed because of memory")


try:
    main()
finally:
    if not args.keep:
        sh("docker", "rm", "-f", "-v", NAME, check=False)
