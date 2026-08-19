# Testing

celld makes three important promises:

- An acknowledged write is durable.
- A cell has one writer at a time. It never has two.
- Code written for Cloudflare Workers and Durable Objects operates the
  same on celld.

We try to break each promise at the layer where a failure shows most
clearly. We test the API contract with differential execution against the
Cloudflare runtime. We test the coordination protocol with deterministic
simulation. We test the full system with fault injection on live fleets.

The celld-specific named HTTP egress contract cannot be differential against
workerd. Its host-runtime test runs two named Cells concurrently through one
binding and observes the receiver boundary. With `CELLD_OUTPUT_GATE=0`
selected, the test withholds a fake replication durability acknowledgement
and proves the bound send remains behind that prior-write gate. It also
attempts every reserved-header spoof, exercises
stateless and unnamed denial, rejects absolute targets, checks manual redirect
behavior against a second origin, and proves restricted global HTTP and both
outbound WebSocket forms fail while the named binding succeeds. It also tries
to read and forge the persisted Cell name through direct SQL, schema changes,
a view, and a trigger before proving the receiver still observes the original
host-associated name. Separate configuration tests cover canonicalization,
malformed records, duplicates, and manifest- plus host-derived `env`
collisions; a send-boundary test makes active-event cancellation win before
reqwest can receive the request.

## Conformance: two runtimes, one output

We test the compatibility promise differentially. We run each Workers and
Durable Objects program twice: once on workerd, the runtime binary that
Cloudflare operates in production, and once on celld, on identical bytes.
The two outputs must be equal. This shows two facts at once: the program
is real Cloudflare code, because workerd accepts it, and celld obeys the
contract, because the outputs are equal. A test cannot agree with our own
runtime by accident.

The corpus only grows. When celld gets a new API surface, we add fixtures
for that surface, and the fixtures must give equal output on the two
engines. We also port test suites from workerd itself: the Durable
Objects contract, the web-platform globals, and the upstream Web Platform
Tests. Before a release, we also replay scenarios through the full
`celld` binary in each deployment mode: storage, SQL, alarms, streams,
WebSockets, and lifecycle.

## Simulation: the protocol under adversarial schedules

The dangerous bugs live in the coordination: a crash during an ownership
handoff, a lease renewal that races a takeover, an alarm that fires
against a partially restored cell. These windows are nanoseconds wide and
open rarely, so a test cannot wait for them.

Thus the coordination protocol is a
[pure decision core](https://github.com/denoland/celld/tree/main/crates/logic)
with no I/O of its own: the clock, the randomness, and the object store
are interfaces, and a simulator drives the core. The simulated store
injects latency, compare-and-swap races, and lost responses; the clocks
drift apart; a node can crash at each await point. Scripted adversaries
play the cells: a handler that never returns, a write stream that stops
halfway. V8 stays out of the simulation, because V8 is not deterministic.

A seeded scheduler drives each run, so a failure is not a fluke: the seed
replays it exactly, every time, and we keep the seed until the bug is
dead. We examine each property for safety (two writers in one epoch, a
lost acknowledged write, an expired lease that comes back) and for
liveness (each armed alarm fires, and ownership settles on one node after
a crash). A property must survive tens of thousands of seeds, and the
core protocols have run through millions of different schedules.

Simulation has a known failure mode: the checker that cannot fail. Thus
we also test the checkers: we run deliberately broken variants of the
protocol against the properties, and the properties must find the damage.
A suite that stays green against a broken protocol is a broken suite.

## Live fleets: what simulation cannot see

Simulation cannot see the real S3 tail latency, the real kernel and
filesystem behavior, or V8 under memory pressure. The third layer is
therefore a permanent fleet lab: standard VMs from standard providers,
and a real bucket. The workloads rotate: chat rooms under many WebSocket
connections, working sets that shift across tens of thousands of cells
(each cell has a unique checksum), deployment cutovers under load, and
runs that fill the nodes to the memory limit. The lab qualifies each
release, and between releases it pushes the density and the fault
coverage further. Each run makes an archived evidence bundle: the
configuration, the verification sweeps, the node journals, the kernel
logs, and the phase timings. We keep a red run with the same care as a
green run, because a failure that the harness caught is a result, not a
retry.

We inject the faults between verification passes. A pass fetches each
cell through different nodes and compares the durable state exactly: the
status, the body, and the full message ledger. Each run therefore has a
clean picture before the fault and after it. A cell can be unavailable
for a short time while its ownership moves, but its committed state must
stay complete, and a live node must serve that state again.

The scenarios attack every seam that we know. We stop a node with
`SIGKILL` in the middle of a write stream and delete its local database,
so the recovery can only come from the bucket: every acknowledged write
comes back, because the output gate held each response until the write
was durable. We freeze an owner node, write to its cells through other
nodes, and unfreeze it: the node sees that its lease moved and refuses to
serve the old state, and each write from the other nodes lands exactly
one time. One epoch has at most one writer. We cut a node off from the
bucket, and it fences itself, because a node that cannot replicate must
not own cells. We throttle the bucket, so it answers each request with a
429: the engine slows to the write rate of the store and does not amplify
the throttle, because a node that knows its replicated position does not
ask a slow store for extra listings. We stop a full host at the provider
level in the middle of a workload: its cells move to the other nodes, and
when the host returns, it joins again with no duplicate residency. Across
every run of every scenario, no acknowledged write was lost and no
committed state was damaged; the verification sweeps show zero body
faults, zero status faults, and zero lost messages.

## A few numbers we trust

Each number includes the condition of its measurement. A number without
its conditions has no value.

- **The epoch fence holds under contention.** Five hundred claimants
  tried at the same time to own the same cells: 5,500 attempts, one
  writer for each epoch, zero violations.
- **A warm resident request is local.** A request to a resident cell does
  zero bucket operations and returns in p50 ~1.1 ms and p99 ~7 ms (a
  fixed-host measurement). Only a cold activation touches object storage.
- **A durable write costs one bucket round trip.** The response waits
  until the write is in the bucket; that is the meaning of RPO=0, and the
  storage round trip is therefore the minimum latency for one write.
  Concurrent writes to one cell join one shared upload, so the throughput
  of one cell is not one round trip for each write.
- **Restores are fast.** A 62 MB cell restores from the bucket in 1.35 s,
  and placement handles a restore as normal work, not as an emergency
  procedure.
- **Ten small nodes held real scale.** A fleet of ten nodes, each with 4
  vCPU and 8 GB, held 10,000 resident cells and 20,000 concurrent
  WebSocket connections. We stopped two of the ten nodes, and the data of
  every cell was available again on another node in ~11 s at the tail
  (with reserve headroom).

## The failure edges we intend to find

We must also know where a policy stops, so we record the edges instead of
tuning them away. The clearest edge is the reserve headroom: a fleet that
is full to its resident limit has no space for the cells of a lost node,
so a failure of more than one node at the limit degrades the service,
and a fleet with headroom does not. We measure both sides of that line,
the good restoration with reserve and the red case without, because this
measurement is part of the work.

If you find an edge that we did not find, tell us: a schedule that breaks
a promise, a fault that we did not inject, a number that you cannot
reproduce. That is exactly the bug report that we want:
[github.com/denoland/celld/issues](https://github.com/denoland/celld/issues).
