#!/usr/bin/env python3
"""An infinispan-rs member and two Infinispan 15.0.19.Final members on one cache, each in its own container.

Writes of every member are read on every member; members of either kind join, leave and are killed, the coordinator included,
and after each step every member must report one same stable topology and hold every entry. Entries are also removed
while a member joins, with the Rust member and Java members on either side of the state transfer; the joiner must hold
none of them. The cluster executor runs between them, a Java member is refused by a Rust one whose blocking executor is
full, and members of both kinds select each other by site, rack and machine. It fails on the first thing that does not
happen.

The clusters, one after the other: a REPL_SYNC cache; a DIST_SYNC cache with two owners, through the same steps, where
every member reads every entry, each entry is held by exactly two members, and each member writes a key of every primary
and backup; a DIST_SYNC cache with one owner, through joins and a leave that takes the only copies with it; then, each
with a REPL_SYNC cache and a DIST_SYNC one with two owners, members that have a site, rack and machine, and the removals.
In one more, the Rust member is the one that places the segments of such members.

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
  fillall <prefix> <n> -> OK (one putAll)  refill <prefix> <n> -> OK <previous values that were right> (getAndPutAll)
  read <key>, checkr <prefix> <n>: get and check through the cache, from an owner when this member is none
  owners <key> -> OWNERS <primary> <backup>... (Java members only)
  size -> SIZE <local entries>             topology -> TOPOLOGY <id> <phase> <members> <owners hash>
  view -> VIEW <members of the cluster view>
  stream count|iterate <prefix|-> <key|name|-> -> OK <results> [<sum of their Java hash codes>]
      over entrySet().stream(), filtered on the values' prefix and mapped to the key or the value's name
  unknownop <count|iterate> -> OK refused    a stream with a mapToInt, which the Rust member refuses (Java only)
  collect <filter> -> OK <letter=count,...> of the values of the entries the filter keeps
  foreach remove <prefix> -> OK             a forEach that removes the keys of the values with this prefix
  foreach lifespan <prefix> <ms> -> OK      a forEach that gives those entries a lifespan
  sopen <prefix|-> <map> -> OK <read>       sdrain -> OK <results> <sum>: one iteration, read in two parts
  leave -> LEFT
A key written as @id is a message of the registered schema, any other a string.
"""

import itertools
import os
import pathlib
import queue
import re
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
ANSWERS = ("JOINED", "OK", "VALUE", "BAD", "SIZE", "TOPOLOGY", "VIEW", "OWNERS", "LEFT", "ERROR")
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

    def __init__(self, name, run, owners, location=()):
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
        args += ["/stack.xml", "cluster", name, str(owners), *location]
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


def java_hash(s):
    h = 0
    for c in s:
        h = (31 * h + ord(c)) & 0xFFFFFFFF
    return h


def signed(h):
    h &= 0xFFFFFFFF
    return h - (1 << 32) if h >= 1 << 31 else h


STREAMS = (("-", "-"), ("v1", "-"), ("v1", "key"), ("-", "name"), ("v2", "name"))


class Cluster:
    def __init__(self, owners):
        self.owners = owners  # 0: replicated
        self.members = {}  # in join order: the first is the coordinator
        self.places = {}  # name -> its site, rack and machine, or nothing
        self.runs = 0  # numbers the members' logs
        self.filled = {}  # prefix -> entry count, what every member must hold
        self.single = {}  # key -> value or None, what every member must hold

    def entries(self):
        return sum(self.filled.values()) + sum(v is not None for v in self.single.values())

    def start(self, name, churn=True, location=()):
        """Starts `name` and waits until it joined, while the others keep writing."""
        self.runs += 1
        writer = next(iter(self.members.values()), None)
        member = Member(name, self.runs, self.owners, location)
        if writer and churn:
            prefix = f"join{self.runs}-"
            writer.send(f"fill {prefix} 200")
        member.answer("JOINED")
        if writer and churn:
            writer.answer("fill")
            self.filled[prefix] = 200
        self.members[name] = member
        self.places[name] = location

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
        """One stable topology, and every entry where it belongs: on every member of a replicated cache, on as many
        members as it has owners in a distributed one, and read by every member."""
        topology = self.stable()
        if self.owners:
            self.verify_distributed()
        else:
            for member in self.members.values():
                for prefix, n in self.filled.items():
                    member.expect(f"check {prefix} {n}", "BAD 0")
                for key, value in self.single.items():
                    member.expect(f"get {key}", f"VALUE {value or 'null'}")
                member.expect("size", f"SIZE {self.entries()}")
        return topology

    def verify_distributed(self):
        copies = min(self.owners, len(self.members))
        members = self.members.values()
        for member in members:
            for prefix, n in self.filled.items():
                member.expect(f"checkr {prefix} {n}", "BAD 0")
            for key, value in self.single.items():
                member.expect(f"read {key}", f"VALUE {value or 'null'}")
        for prefix, n in self.filled.items():
            held = sum(n - int(m.ask(f"check {prefix} {n}").split(" ")[1]) for m in members)
            if held != n * copies:
                raise Failure(f"{prefix}: {held} copies of {n} entries, not {n * copies}")
        for key, value in self.single.items():
            held = [m.ask(f"get {key}") for m in members]
            wanted = copies if value else 0
            if held.count("VALUE null") != len(held) - wanted or (value and held.count(f"VALUE {value}") != wanted):
                raise Failure(f"{key} = {value}: held as {held}, not on {wanted} members")
        # no member holds anything else, a stale copy of a segment it gave up included
        sizes = {m.name: int(m.ask("size").split(" ")[1]) for m in members}
        if sum(sizes.values()) != self.entries() * copies:
            raise Failure(f"sizes {sizes} do not add up to {copies} copies of {self.entries()} entries")

    def sizes(self):
        return {name: int(member.ask("size").split(" ")[1]) for name, member in self.members.items()}

    def leave_with_the_only_copies(self, name):
        """One owner: the survivors keep the entries they held and the leaver's are gone."""
        held = self.sizes()
        if not held[name]:
            raise Failure(f"{name} holds nothing to take with it: {held}")
        self.leave(name)
        topology = self.stable()
        after = self.sizes()
        # the survivors may move segments between themselves, with their entries: only the total is fixed
        if sum(after.values()) != self.entries() - held[name]:
            raise Failure(f"{name} left with {held[name]} of {self.entries()} entries: {held} became {after}")
        for member in self.members.values():
            missing = 0
            for prefix, n in self.filled.items():
                missing += int(member.ask(f"checkr {prefix} {n}").split(" ")[1])
            for key, value in self.single.items():
                missing += value is not None and member.ask(f"read {key}") != f"VALUE {value}"
            if missing != held[name]:
                raise Failure(f"{member.name} misses {missing} entries, {name} held {held[name]}")
        print(f"PASS {name} left with its {held[name]} entries, the others kept theirs: topology {topology}, {sum(after.values())} entries", flush=True)

    def owners_of(self, key):
        java = next(m for name, m in self.members.items() if name != "rs")
        # a located member prints as java1(site-id=lon, rack-id=r1, machine-id=m1)
        answer = re.sub(r"\([^)]*\)", "", java.ask(f"owners {key}")).split(" ")[1:]
        return tuple(next(n for n in NAMES if owner.startswith(n)) for owner in answer)

    def keys_of_every_owner(self, stem):
        """Keys whose owners are, between them, every choice of primary and backups among the members that is spread
        over as many sites, then racks, then machines as there can be. No key has other owners."""
        if not self.owners:
            return [stem]
        copies = min(self.owners, len(self.members))
        choices = list(itertools.permutations(self.members, copies))
        spread = {c: [len({self.places[name][:n] for name in c}) for n in (1, 2, 3)] for c in choices}
        wanted = {c for c in choices if spread[c] == max(spread.values())}
        found = {}
        for i in range(1000):
            owners = self.owners_of(f"{stem}-{i}")
            if owners not in wanted:
                raise Failure(f"{stem}-{i} is on {owners}, not spread as {sorted(wanted)}")
            found.setdefault(owners, f"{stem}-{i}")
            if len(found) == len(wanted):
                return list(found.values())
        raise Failure(f"{stem}: only the owners {list(found)} in 1000 keys")

    def exchange(self):
        """Each member writes, overwrites, computes and removes; every member reads the result. In a distributed cache
        it does so as primary owner, as backup and as neither."""
        self.runs += 1
        read = "read" if self.owners else "get"
        for writer in self.members.values():
            for kind in ("", "@"):
                for key in self.keys_of_every_owner(f"{kind}{writer.name}-{self.runs}"):
                    for command, answer, held in (
                        (f"put {key} a", "OK null", "a"),
                        (f"put {key} b", "OK a", "b"),
                        (f"compute {key} c", "OK bc", "bc"),
                        (f"remove {key}", "OK bc", None),
                        (f"compute {key} d", "OK d", "d"),
                    ):
                        writer.expect(command, answer)
                        for reader in self.members.values():
                            reader.expect(f"{read} {key}", f"VALUE {held or 'null'}")
                        self.single[key] = held

    def batches(self):
        """Each member writes many entries at once, then writes them again and reads back what was there."""
        self.runs += 1
        for name, writer in self.members.items():
            for stem in ("", "@"):
                prefix = f"{stem}all-{name}-{self.runs}-"
                writer.expect(f"fillall {prefix} 40", "OK")
                writer.expect(f"refill {prefix} 40", "OK 40")
                self.filled[prefix] = 40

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

    def results(self, filtered, mapped):
        """What a stream over the whole cache gives: its count and the sum of the results' hash codes."""
        entries = [(f"{prefix}{i}", f"v{i}") for prefix, n in self.filled.items() for i in range(n)]
        entries += [(key, value) for key, value in self.single.items() if value is not None]
        if filtered != "-":
            entries = [e for e in entries if e[1].startswith(filtered)]
        results = [k if mapped == "key" else v if mapped == "name" else f"{k}={v}" for k, v in entries]
        return len(results), signed(sum(map(java_hash, results)))

    def streams(self):
        """Every member, Java or Rust, starts each stream and gets every result once."""
        for filtered, mapped in STREAMS:
            count, total = self.results(filtered, mapped)
            for member in self.members.values():
                member.expect(f"stream count {filtered} {mapped}", f"OK {count}")
                member.expect(f"stream iterate {filtered} {mapped}", f"OK {count} {total}")
        self.collect()
        # with one owner a Java member has to ask the Rust member for what it holds
        for name, member in self.members.items():
            if name != "rs" and "rs" in self.members and self.owners == 1:
                for terminal in ("count", "iterate"):
                    member.expect(f"unknownop {terminal}", "OK refused")
        self.for_each()

    def collect(self):
        """Every member, Java or Rust, groups and counts the letters of the values of each stream, and gets the same."""
        for filtered in sorted({filtered for filtered, _ in STREAMS}):
            command = "collect " + filtered
            answers = {name: member.ask(command) for name, member in self.members.items()}
            if len(set(answers.values())) != 1 or not next(iter(answers.values())).startswith("OK "):
                raise Failure(f"{command}: the members answer differently: {answers}")

    def for_each(self):
        """Every member, Java or Rust, starts a `forEach` that writes from the owner of each entry: one removes keys, one
        shortens lifespans. Afterwards no member sees any of the entries."""
        self.runs += 1
        gone = []
        for name, member in self.members.items():
            for kind in ("remove", "lifespan"):
                prefix = f"fe{self.runs}{name}{kind}_"
                keys = [f"{prefix}{i}" for i in range(30)]
                for key in keys:
                    member.expect(f"put {key} {key}", "OK null")
                member.expect(f"foreach {kind} {prefix}" + (" 1500" if kind == "lifespan" else ""), "OK")
                gone.append((prefix, keys))
        time.sleep(2)
        for member in self.members.values():
            for prefix, keys in gone:
                member.expect(f"stream count {prefix} -", "OK 0")
                for key in keys[::7]:
                    member.expect(f"read {key}", "VALUE null")

    def held_streams(self, what, change, joining=False):
        """Every member reads part of an iteration, `change` changes the members, and each that stayed reads the rest:
        every entry once. Through a join only the Rust member holds one: a 15.0.19 member's own iteration, left half
        read while a member joins, sometimes never ends, in a cluster of Java members alone too."""
        holders = [m for name, m in self.members.items() if not joining or name == "rs"]
        for member in holders:
            member.expect("sopen - -", "OK 50")
        change()
        self.stable()
        count, total = self.results("-", "-")
        stayed = [m for m in holders if self.members.get(m.name) is m]
        for member in stayed:
            member.expect("sdrain", f"OK {count} {total}")
        print(f"PASS iterations of {[m.name for m in stayed]} held through {what}: {count} entries each", flush=True)

    def removes_through_a_join(self, joiner, remover, n=2000):
        """`remover` removes entries while `joiner` joins and receives state from the others: none comes back on it.

        The members that were up are not checked. A remove run again on a new primary owner that had applied it as a
        backup is not sent on by a 15.0.19 member, so now and then one of them keeps an entry, in a cluster of Java
        members alone too."""
        self.runs += 1
        prefix = f"gone{self.runs}-"
        by = self.members[remover]
        by.expect(f"fill {prefix} {n}", "OK")
        member = Member(joiner, self.runs, self.owners)
        deadline = time.monotonic() + TIMEOUT
        while int(by.ask("topology").split(" ")[3]) == len(self.members):
            if time.monotonic() > deadline:
                raise Failure(f"{joiner} did not appear in {remover}'s topology")
            time.sleep(0.01)
        for i in range(n):
            by.send(f"remove {prefix}{i}")
        for i in range(n):
            by.answer(f"remove {prefix}{i}")
        member.answer("JOINED")
        self.members[joiner] = member
        self.stable()
        # `check` counts what is not there: all of them
        member.expect(f"check {prefix} {n}", f"BAD {n}")
        print(f"PASS {n} entries removed by {remover} while {joiner} joined {[m for m in self.members if m != joiner]}: it holds none", flush=True)

    def step(self, what):
        topology = self.verify()
        self.exchange()
        self.batches()
        self.verify()
        self.streams()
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
    if not cluster.owners:
        cluster.schema()
    cluster.executor()
    cluster.backpressure()
    cluster.held_streams("a Java member's leave", lambda: cluster.leave("java2"))
    cluster.step("a Java member left")
    cluster.held_streams("a Java member's join", lambda: cluster.start("java2", churn=False), joining=True)
    cluster.step("it joined again")
    cluster.held_streams("the Rust member's leave", lambda: cluster.leave("rs"))
    cluster.step("the Rust member left")
    cluster.start("rs", churn=False)  # no Rust iteration can be open before it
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


def locations(cluster):
    """A cluster whose members have a site, rack and machine. The Rust member moves, to share with java1 its
    machine, then its site alone, then nothing but the names of its rack and machine."""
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


def rust_places(cluster):
    """The Rust member creates the cache, so its choice of a consistent hash factory is the cluster's: a key is not on the
    two members of one machine."""
    for name, place in (("rs", ("lon", "r1", "m1")), ("java1", ("lon", "r1", "m1")), ("java2", ("lon", "r1", "m2"))):
        cluster.start(name, location=place)
    cluster.step("the Rust member placed the segments of located Java members")


def kills(cluster):
    """Members that vanish without leaving, from rs, java1, java2 in that join order: a member of either kind, then a
    coordinator of either kind."""
    cluster.held_streams("a Java member's kill", lambda: cluster.kill("java2"))
    cluster.step("a Java member was killed")
    cluster.start("java2")
    cluster.step("it joined again")
    cluster.leave("rs")
    cluster.step("the Rust coordinator left")
    cluster.start("rs")
    cluster.step("the Rust member joined again")
    cluster.held_streams("the Rust member's kill", lambda: cluster.kill("rs"))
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


def one_owner(cluster):
    """Joins, then a Rust member's leave: with one owner, what a member that leaves held is gone."""
    cluster.start("java1")
    for prefix in ("start-", "@start-"):
        cluster.members["java1"].expect(f"fill {prefix} 100", "OK")
        cluster.filled[prefix] = 100
    cluster.start("rs")
    cluster.step("the Rust member joined a Java coordinator")
    cluster.start("java2")
    cluster.step("a Java member joined")
    cluster.leave_with_the_only_copies("rs")


# who is up, who joins and who removes meanwhile: the Rust member among the givers of state to a Java joiner, as its
# coordinator and not, and the Rust member receiving from Java members
REMOVALS = ((("java1", "rs"), "java2", "java1"), (("rs", "java1"), "java2", "rs"), (("java1", "java2"), "rs", "java1"))


def removals(owners):
    """A new cluster for each layout: a member that left would still be dialled by the others for a while."""
    for up, joiner, remover in REMOVALS:
        cluster = Cluster(owners)
        for name in up:
            cluster.start(name)
        cluster.removes_through_a_join(joiner, remover)
        cleanup_members()


def cleanup_members():
    docker("rm", "-f", "-v", *(f"{PREFIX}-{n}" for n in NAMES), check=False, capture_output=True)


def cleanup():
    docker("rm", "-f", "-v", *(f"{PREFIX}-{n}" for n in (*NAMES, "build")), check=False, capture_output=True)
    docker("network", "rm", PREFIX, check=False, capture_output=True)


def main():
    cleanup()
    build()
    runs = ((0, scenario), (2, scenario), (1, one_owner), (0, locations), (2, locations), (2, rust_places),
            (0, removals), (2, removals))
    for owners, steps in runs:
        print("CACHE " + (f"DIST_SYNC, {owners} owners" if owners else "REPL_SYNC"), flush=True)
        docker("network", "create", PREFIX, stdout=subprocess.DEVNULL)
        try:
            steps(owners) if steps is removals else steps(Cluster(owners))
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
