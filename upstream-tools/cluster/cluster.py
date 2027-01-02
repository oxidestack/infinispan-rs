#!/usr/bin/env python3
"""An infinispan-rs member and two Infinispan 15.0.19.Final members on one REPL_SYNC cache, each in its own container.

Writes of every member are read on every member; members of either kind join, leave and are killed, the coordinator included,
and after each step every member must report one same stable topology and hold every entry. The cluster executor runs
between them, a Java member is refused by a Rust one whose blocking executor is full, and members of both kinds select
each other by site, rack and machine. It fails on the first thing that does not happen.

Needs Docker and the sibling checkouts jgroups-rs and caffeine-rs. Images are built for the host's architecture.

  INFINISPAN_RS_CLUSTER_PREFIX  the names of the containers, the network and the Java image (default infinispan-rs-cluster)
  INFINISPAN_RS_CLUSTER_CACHE   cargo home, target directory and the logs (default target/cluster-cache)

After a member is killed it prints how long it took until every survivor had installed a view without it.

Every member answers one line per command (ClusterMember.java and examples/cluster_node.rs):
  put|compute <key> <value>, remove <key>  -> OK <previous or new value|null>
  alien <key>  -> OK refused <type id>, for a value of a type another member's schema lacks
  reload, seen, fail <message>, alienfn  -> OK <every member's answer or failure, sorted, joined with ;>
  record <text>  -> OK, once a Runnable ran on every member
  burst <name> (Java), two Runnables at once for the member <name>  -> OK <how each ended, sorted, joined with ;>
  pool <threads> <queue> (Rust), its blocking executor's bounds  -> OK
  where <ClusterExecutionPolicy>  -> OK <the names of the members it selects, sorted, joined with ;>
  get <key> -> VALUE <value|null>          fill <prefix> <n> -> OK          check <prefix> <n> -> BAD <count>
  size -> SIZE <local entries>             topology -> TOPOLOGY <id> <phase> <members> <owners hash>
  view -> VIEW <members of the cluster view>
  leave -> LEFT
A key written as @id is a message of the registered schema, any other a string.
"""

import os
import pathlib
import queue
import subprocess
import sys
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
TOOLS = ROOT / "upstream-tools"
PREFIX = os.environ.get("INFINISPAN_RS_CLUSTER_PREFIX", "infinispan-rs-cluster")
CACHE = pathlib.Path(os.environ.get("INFINISPAN_RS_CLUSTER_CACHE", ROOT / "target" / "cluster-cache")).resolve()
RUST_IMAGE = "rust:1.99.1-trixie@sha256:8a4e90c7946b74626488b1446f712c0fe0ed1a596cbd3d871684bc9c5433ae07"
JAVA_IMAGE = PREFIX + "-java"
ANSWERS = ("JOINED", "OK", "VALUE", "BAD", "SIZE", "TOPOLOGY", "VIEW", "LEFT", "ERROR")
NAMES = ("java1", "rs", "java2")
TIMEOUT = 120


class Failure(Exception):
    pass


def docker(*args, check=True, **kw):
    return subprocess.run(["docker", *args], check=check, **kw)


def build():
    docker("build", "-q", "-t", JAVA_IMAGE, "-f", str(TOOLS / "cluster" / "java.Dockerfile"), str(TOOLS))
    for d in ("cargo", "target", "bin", "logs"):
        (CACHE / d).mkdir(parents=True, exist_ok=True)
    mounts = []
    for repo in (ROOT, ROOT.parent / "jgroups-rs", ROOT.parent / "caffeine-rs"):
        name = "infinispan-rs" if repo == ROOT else repo.name
        mounts += ["-v", f"{repo.resolve()}:/w/{name}:ro"]
    docker(
        "run", "--rm", "--name", PREFIX + "-build", "--user", f"{os.getuid()}:{os.getgid()}", *mounts,
        "-v", f"{CACHE}:/cache", "-e", "HOME=/tmp", "-e", "CARGO_HOME=/cache/cargo", "-e", "CARGO_TARGET_DIR=/cache/target",
        "-w", "/w/infinispan-rs", RUST_IMAGE, "sh", "-ec",
        "cargo build --locked --release --example cluster_node && cp /cache/target/release/examples/cluster_node /cache/bin/",
    )


class Member:
    """A running member: its container's stdin and the answer lines of its stdout."""

    def __init__(self, name, run, location=()):
        self.name = name
        self.container = f"{PREFIX}-{name}"
        self.answers = queue.Queue()
        self.log = open(CACHE / "logs" / f"{name}-{run}.log", "w", buffering=1)
        args = ["docker", "run", "-i", "--rm", "--name", self.container, "--network", PREFIX,
                "--network-alias", name, "--hostname", name, "-v", f"{TOOLS / 'cluster' / 'stack.xml'}:/stack.xml:ro"]
        if name == "rs":
            args += ["-v", f"{CACHE / 'bin'}:/h:ro", RUST_IMAGE, "/h/cluster_node"]
        else:
            args += [JAVA_IMAGE]
        args += ["/stack.xml", "cluster", name, *location]
        self.process = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.process.stdout:
            self.log.write(line)
            if line.split(" ", 1)[0].rstrip("\n") in ANSWERS:
                self.answers.put(line.rstrip("\n"))
        self.answers.put(None)

    def send(self, command):
        self.log.write(f">>> {command}\n")
        self.process.stdin.write(command + "\n")
        self.process.stdin.flush()

    def answer(self, what):
        try:
            line = self.answers.get(timeout=TIMEOUT)
        except queue.Empty:
            raise Failure(f"{self.name}: no answer to '{what}' in {TIMEOUT} s") from None
        if line is None:
            raise Failure(f"{self.name}: ended while answering '{what}'")
        if line.startswith("ERROR"):
            raise Failure(f"{self.name}: '{what}': {line}")
        return line

    def ask(self, command):
        self.send(command)
        return self.answer(command)

    def expect(self, command, wanted):
        got = self.ask(command)
        if got != wanted:
            raise Failure(f"{self.name}: '{command}' answered '{got}', not '{wanted}'")

    def wait_end(self):
        self.process.wait(timeout=TIMEOUT)
        self.reader.join(timeout=TIMEOUT)
        self.log.close()


class Cluster:
    def __init__(self, runs=0):
        self.members = {}  # in join order: the first is the coordinator
        self.runs = runs  # numbers the members' logs
        self.filled = {}  # prefix -> entry count, what every member must hold
        self.single = {}  # key -> value or None, what every member must hold

    def entries(self):
        return sum(self.filled.values()) + sum(v is not None for v in self.single.values())

    def start(self, name, churn=True, location=()):
        """Starts `name` and waits until it joined, while the others keep writing."""
        self.runs += 1
        writer = next(iter(self.members.values()), None)
        member = Member(name, self.runs, location)
        if writer and churn:
            prefix = f"join{self.runs}-"
            writer.send(f"fill {prefix} 200")
        member.answer("JOINED")
        if writer and churn:
            writer.answer("fill")
            self.filled[prefix] = 200
        self.members[name] = member

    def leave(self, name):
        member = self.members.pop(name)
        member.expect("leave", "LEFT")
        member.wait_end()

    def kill(self, name):
        """Kills `name` and times the new view: from the kill until every survivor reports one without it."""
        role = "coordinator" if name == next(iter(self.members)) else "member"
        member = self.members.pop(name)
        docker("kill", member.container, stdout=subprocess.DEVNULL)
        killed = time.monotonic()
        waiting = list(self.members.values())
        while waiting:
            waiting = [m for m in waiting if m.ask("view") != f"VIEW {len(self.members)}"]
            if waiting:
                if time.monotonic() - killed > TIMEOUT:
                    raise Failure(f"{[m.name for m in waiting]}: {name} still in the view {TIMEOUT} s after its kill")
                time.sleep(0.05)
        print(f"TIME killed {role} {name}: new view on every survivor after {time.monotonic() - killed:.1f} s", flush=True)
        member.wait_end()

    def stable(self):
        """Every member reports the same topology: no rebalance, exactly the members that are up."""
        deadline = time.monotonic() + TIMEOUT
        while True:
            seen = {}
            for name, member in self.members.items():
                _, topology, phase, count, owners = member.ask("topology").split(" ")
                seen[name] = (int(topology), phase.replace("_", "").upper(), int(count), int(owners))
            one = set(seen.values())
            if len(one) == 1:
                _, phase, count, _ = next(iter(one))
                if phase == "NOREBALANCE" and count == len(self.members):
                    return next(iter(one))[0]
            if time.monotonic() > deadline:
                raise Failure(f"no stable topology of {list(self.members)}: {seen}")
            time.sleep(0.2)

    def verify(self):
        """One stable topology, and every member holds every entry itself."""
        topology = self.stable()
        for member in self.members.values():
            for prefix, n in self.filled.items():
                member.expect(f"check {prefix} {n}", "BAD 0")
            for key, value in self.single.items():
                member.expect(f"get {key}", f"VALUE {value or 'null'}")
            member.expect("size", f"SIZE {self.entries()}")
        return topology

    def exchange(self):
        """Each member writes, overwrites, computes and removes; every member reads the result."""
        self.runs += 1
        for writer in self.members.values():
            for kind in ("", "@"):
                key = f"{kind}{writer.name}-{self.runs}"
                for command, answer, held in (
                    (f"put {key} a", "OK null", "a"),
                    (f"put {key} b", "OK a", "b"),
                    (f"compute {key} c", "OK bc", "bc"),
                    (f"remove {key}", "OK bc", None),
                    (f"compute {key} d", "OK d", "d"),
                ):
                    writer.expect(command, answer)
                    for reader in self.members.values():
                        reader.expect(f"get {key}", f"VALUE {held or 'null'}")
                    self.single[key] = held

    def schema(self):
        """The application's schema, a Java SerializationContextInitializer on the Java members and a Schema on the
        Rust one: a message each member writes is read on every member, a registered bi-function runs from each, and a
        value of a type a receiver lacks is refused there, its sender told which."""
        for name, type_id in (("java1", 100004), ("rs", 100009), ("java2", 100004)):
            self.members[name].expect(f"alien alien-{name}", f"OK refused {type_id}")
        self.step("messages and a bi-function of the application's schema cross every member, unknown types do not")

    def executor(self):
        """The cluster executor from each member: Keycloak's certificate reload and a Runnable run on every member,
        a function's answers and failures return, and a function type a receiver lacks is refused by it."""
        names = sorted(self.members)
        for name, member in self.members.items():
            member.expect("reload", "OK " + ";".join("null" for _ in names))
            member.expect(f"record from-{name}", "OK")
            member.expect("seen", "OK " + ";".join(f"{n}=reload,from-{name}" for n in names))
            member.expect("fail boom", "OK " + ";".join("IllegalStateException:boom" for _ in names))
        # a member does not decode its own submission: only the others' schemas count
        self.members["java1"].expect("alienfn", "OK null;null;unknown:100013")
        self.members["rs"].expect("alienfn", "OK null;unknown:100014;unknown:100014")
        self.step("the cluster executor ran functions and a runnable between every member")

    def backpressure(self):
        """A Rust member with one blocking thread and no queue runs one of two runnables a Java member sends it at once
        and refuses the other; the Java member reads the refusal."""
        rs = self.members["rs"]
        rs.expect("pool 1 0", "OK")
        self.members["java1"].expect("burst rs", "OK CacheBackpressureFullException;ran")
        rs.expect("pool 150 5000", "OK")
        self.step("a Java member read the refusal of a full blocking executor")

    def located(self, places):
        """Every member selects by every policy what lies, from its own site, rack and machine, where the policy says."""
        levels = {"SITE": 1, "RACK": 2, "MACHINE": 3}
        for name, member in self.members.items():
            for level, n in levels.items():
                for prefix, same in (("SAME", True), ("DIFFERENT", False)):
                    selected = sorted(other for other in self.members if (places[other][:n] == places[name][:n]) == same)
                    if selected:
                        member.expect(f"where {prefix}_{level}", "OK " + ";".join(selected))

    def step(self, what):
        topology = self.verify()
        self.exchange()
        self.verify()
        print(f"PASS {what}: topology {topology}, {len(self.members)} members, {self.entries()} entries", flush=True)


def scenario(cluster):
    cluster.start("java1")
    for prefix in ("start-", "@start-"):
        cluster.members["java1"].expect(f"fill {prefix} 100", "OK")
        cluster.filled[prefix] = 100
    cluster.start("rs")
    cluster.step("the Rust member joined a Java coordinator")
    cluster.start("java2")
    cluster.step("a Java member joined")
    cluster.schema()
    cluster.executor()
    cluster.backpressure()
    cluster.leave("java2")
    cluster.step("a Java member left")
    cluster.start("java2")
    cluster.step("it joined again")
    cluster.leave("rs")
    cluster.step("the Rust member left")
    cluster.start("rs")
    cluster.step("it joined again")
    cluster.leave("java1")
    cluster.step("the Java coordinator left")
    # the order is java2, rs: the Rust member coordinates once java2 is gone
    cluster.start("java1")
    cluster.leave("java2")
    cluster.step("the Rust member is the coordinator of a Java member")
    cluster.start("java2")
    cluster.step("a Java member joined a Rust coordinator")
    kills(cluster)
    for name in list(cluster.members):
        cluster.leave(name)
    locations(cluster.runs)


def locations(runs):
    """A second cluster whose members have a site, rack and machine. The Rust member moves, to share with java1 its
    machine, then its site alone, then nothing but the names of its rack and machine."""
    cluster = Cluster(runs)
    places = {"java1": ("lon", "r1", "m1"), "java2": ("lon", "r1", "m2")}
    for name, place in places.items():
        cluster.start(name, location=place)
    for place in (("lon", "r1", "m1"), ("lon", "r2", "m1"), ("par", "r1", "m1")):
        places["rs"] = place
        cluster.start("rs", location=place)
        cluster.step(f"the Rust member joined at {' '.join(place)}")
        cluster.located(places)
        cluster.step(f"every member selected the others by where they are, the Rust member at {' '.join(place)}")
        cluster.leave("rs")


def kills(cluster):
    """Members that vanish without leaving, from rs, java1, java2 in that join order: a member of either kind, then a
    coordinator of either kind."""
    cluster.kill("java2")
    cluster.step("a Java member was killed")
    cluster.start("java2")
    cluster.step("it joined again")
    cluster.leave("rs")
    cluster.step("the Rust coordinator left")
    cluster.start("rs")
    cluster.step("the Rust member joined again")
    cluster.kill("rs")
    cluster.step("the Rust member was killed")
    cluster.start("rs")
    cluster.step("it joined again")
    coordinator = next(iter(cluster.members))
    cluster.kill(coordinator)
    cluster.step(f"the coordinator {coordinator} was killed")
    # java2, rs are left: make the Rust member the coordinator again and kill it
    cluster.start("java1")
    cluster.leave("java2")
    cluster.start("java2")
    cluster.step("the Rust member coordinates two Java members")
    cluster.kill("rs")
    cluster.step("the Rust coordinator was killed")


def cleanup():
    docker("rm", "-f", "-v", *(f"{PREFIX}-{n}" for n in (*NAMES, "build")), check=False, capture_output=True)
    docker("network", "rm", PREFIX, check=False, capture_output=True)


def main():
    cleanup()
    build()
    docker("network", "create", PREFIX, stdout=subprocess.DEVNULL)
    cluster = Cluster()
    try:
        scenario(cluster)
    except Failure as failure:
        print(f"FAIL {failure}", file=sys.stderr)
        print(f"logs: {CACHE / 'logs'}", file=sys.stderr)
        for log in sorted((CACHE / "logs").glob("*.log")):
            print(f"--- {log.name}", file=sys.stderr)
            print("".join(log.read_text(errors="replace").splitlines(keepends=True)[-40:]), file=sys.stderr)
        return 1
    finally:
        cleanup()
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
