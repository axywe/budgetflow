# budgetflow

**Adaptive Receive-Credit Management under a Fixed Aggregate Credit Budget in a
Multiplexed TCP Tunnel**

A multiplexed TCP tunnel in Go with two level receive flow control, a hard
authorization budget over receive credit and four interchangeable window
policies, built to study one problem:

> How should a receiver size per-stream receive targets under a fixed shared
> budget when consumption rates change over time and granted credit cannot be
> revoked?

The formal statement and research questions RQ1–RQ3 are in
[docs/PROPOSAL.md](docs/PROPOSAL.md) §4.

Adaptive credit allocation and receive-window autotuning are established prior
art. This study concerns backoff after a stream has grown and then becomes a
poor consumer, while advertised credit cannot be revoked. Its primary baseline
is `growth-only`; see
[docs/PROPOSAL.md](docs/PROPOSAL.md) §6.

| document | contents |
| --- | --- |
| [docs/PROPOSAL.md](docs/PROPOSAL.md) | the full research plan: question, hypotheses, algorithm, metrics, methodology, schedule |
| [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) | what is built, how it works and why it is built this way |
| [docs/RESULTS.md](docs/RESULTS.md) | every measurement taken, and the boundary of what the evidence covers |
| [docs/DEFECTS.md](docs/DEFECTS.md) | problems that changed the system, the experiment or a conclusion |
| [docs/BIBLIOGRAPHY.md](docs/BIBLIOGRAPHY.md) | the sources behind every literature claim, and how far each is verified |
| [docs/tex/main.tex](docs/tex/main.tex) | thesis proposal in IEEE style (`IEEEtran`, one column); `make latex` builds `docs/tex/build/main.pdf` (Tectonic and compatible Biber required; see [AGENTS.md](AGENTS.md)) |
| [AGENTS.md](AGENTS.md) | rules and invariants for anyone, human or agent, changing the code |
| [experiments/README.md](experiments/README.md) | testbed, network profiles and scenarios |
| [experiments/analysis/README.md](experiments/analysis/README.md) | event log schema and the metrics derived from it |

## The problem

Many logical streams share one TLS/TCP connection. TCP sees a single byte
stream and cannot tell which bytes belong to which stream, which local receiver
reads quickly, or which stream may be paused. The tunnel therefore needs its
own flow control, and the receiver has a fixed budget of receive credit to
hand out — `M` bounds the outstanding authorization, which is what the tunnel
can be held responsible for, not the resident size of the process:

- large fixed windows let one slowly consumed stream occupy the buffer and
  starve the others,
- small fixed windows stall fast streams on a path with a noticeable RTT,
- credit that was already announced cannot be revoked, so any reaction is
  necessarily late.

## Model

For each direction of a logical stream `i`:

| symbol | meaning |
| --- | --- |
| `S_i` | bytes sent by the peer |
| `R_i` | bytes received by the tunnel |
| `C_i` | bytes written to the local socket and released from the buffer |
| `L_i` | absolute offset the receiver has authorised |
| `B_i = R_i - C_i` | bytes queued in the receiving process |
| `E_i = L_i - C_i` | authorised commitment against the budget: queued payload plus unused credit |
| `W_i` | target window |
| `M` | connection authorization budget: the receive credit outstanding across all streams |

Invariants, checked by `Conn.CheckInvariants` and by the tests:

```
C_i <= R_i <= S_i <= L_i
L_sigma - C_sigma <= M
```

`M` bounds the application payload the tunnel is committed to. It is not a
statement about the resident set size of the process, which is measured
separately as a supporting system metric.

## Policies

All four implement the same interface (`internal/flow.Policy`) and run under an
identical round-robin writer with a constant maximum DATA frame size, so any
measured difference is attributable to the window policy alone.

| policy | behaviour |
| --- | --- |
| `static-small` | constant `W = W_min` |
| `static-large` | constant `W = W_max` |
| `growth-only` | geometric growth on repeated fast epochs, never reduced |
| `adaptive` | the same growth, plus prospective backoff on sustained accumulation and a reset to `W_min` after an idle period |

`growth-only` and `adaptive` share one engine, so their growth path is
identical by construction.

### Signals

Growth requires evidence of demand and of fast release:

1. the peer reported `STREAM_BLOCKED`, so the window, not the application, is
   the limit,
2. the window was consumed within `SlowRTTFactor * SRTT` of the previous
   update,
3. the receive queue stayed below `W_i / 4`.

Reduction requires evidence of sustained accumulation: `B_i >= W_i / 2` with an
oldest byte older than `T_slow = max(2 * SRTT, 100 ms)`, or a local write that
has been blocked for longer than `T_slow`. Only the target window is reduced;
an announced limit is never lowered.

## Layout

```
cmd/agent          SOCKS5 front end, client side of the tunnel
cmd/gateway        server side of the tunnel, dials the target servers
cmd/workload       scenario driven load generator, measures completion times
cmd/runcheck       pilot validity, contention, goodput and CPU gates
cmd/analyze        per-run reconstruction, CSV and paired bootstrap
cmd/labrun         fingerprinted, resumable Linux experiment harness
cmd/socks5-connect OpenSSH ProxyCommand over the agent's SOCKS5 port
cmd/tcpcheck       namespace readiness probe
cmd/slow-sink      reproducible slow receiver
cmd/demo-server    bulk, short object and upload endpoints

internal/protocol  frame format, encoder, decoder
internal/tunnel    connection, reader, writer, streams, RTT estimation
internal/flow      receive and send flow control, the four policies, metrics
internal/scheduler round-robin writer and the priority control queue
internal/socks5    SOCKS5 CONNECT front end
internal/telemetry JSON Lines event log and control plane counters
internal/workload  scenario model, SOCKS5 client, load driver, run records
internal/analysis  run validity checks and experimental measurements
internal/experiment run plans, namespaces, CPU, OpenSSH and process lifecycle
internal/testutil  fake clock, controllable writers, workload helpers
internal/cli       flags shared by the agent and the gateway

docs/              implementation notes
experiments/       network profiles, testbed topology, scenarios, analysis notes
```

## Protocol

Fixed 10 byte header, big endian:

```
+--------+--------+-----------+----------+
| Type   | Flags  | Stream ID | Length   |
| 1 byte | 1 byte | 4 bytes   | 4 bytes  |
+--------+--------+-----------+----------+
| Payload (Length bytes)                 |
+----------------------------------------+
```

| frame | purpose |
| --- | --- |
| `OPEN`, `OPEN_OK`, `OPEN_ERROR` | stream setup |
| `DATA` | payload at an absolute offset, the only frame subject to flow control |
| `MAX_STREAM_DATA`, `MAX_DATA` | absolute limits per stream and per connection |
| `STREAM_BLOCKED`, `CONNECTION_BLOCKED` | the sender ran out of credit |
| `FIN`, `RESET` | orderly and abortive close |
| `PING`, `PONG` | control loop RTT |

Limits are absolute, so a repeated or reordered update can never widen a window
twice, and queued updates for the same scope are coalesced instead of queued
again. Control frames never consume credit and are always written before
payload, which is what keeps a window update from waiting behind the data it
would unblock.

## Build and run

```sh
make check          # gofmt, go vet, go test
make race           # tests under the race detector
make cover          # coverage profile, summary and coverage.html
make build          # binaries in ./bin
deploy/lab.sh build # all Linux/amd64 binaries in ./bin/linux-amd64
```

Local smoke run, with a generated self-signed certificate for the testbed:

```sh
experiments/scripts/run-local-demo.sh adaptive

curl -x socks5h://127.0.0.1:1080 -o /dev/null "http://127.0.0.1:9080/bulk?size=67108864"
```

The full Linux path is automated:

```sh
go run ./cmd/labrun -dry-run -repetitions 1 # local plan only
deploy/lab.sh deploy
deploy/lab.sh calibrate                     # required before the pilot
deploy/lab.sh batch                         # resumable paired main batch
deploy/lab.sh fetch
```

The primary interactive workload is the real platform OpenSSH client. It uses
strict run-local host-key pinning and public-key authentication, with
`socks5-connect` as its `ProxyCommand`, and keeps one SSH process/tunnel stream
for the complete marked command series. The persistent HTTP interaction is
retained separately as validation scenario 07.

Manually:

```sh
./bin/gateway -listen 127.0.0.1:8443 -policy adaptive -budget 2MiB -socket-buffer 65536 -events gw.jsonl
./bin/agent   -listen 127.0.0.1:1080 -gateway 127.0.0.1:8443 \
              -ca .tls/gateway-cert.pem -server-name localhost \
              -policy adaptive -budget 2MiB -socket-buffer 65536 \
              -events agent.jsonl -status 1s
```

Both endpoints accept the same parameter flags: `-budget`, `-min-window`,
`-max-window`, `-frame`, `-growth-gate`, `-slow-delay`, `-slow-rtt-factor`,
`-idle-timeout`. Sizes accept binary suffixes, for example `-budget 2MiB`.

The frozen parameter set is `Q = 16 KiB`, `W_min = 4Q = 64 KiB`, `M = 2 MiB`,
`W_max = 1 MiB`, update threshold `50%`, growth gate two epochs. Receive credit
is replenished on the `Q` grid, so a grant cannot depend on how the local socket
split a write. The pilot froze `M` at 2 MiB after `static-large` emitted
`CONNECTION_BLOCKED`, which is what proves a parameter set exercises the shared
budget.

## Measurement

`-events file.jsonl` writes every controller decision as one JSON object; see
`experiments/analysis/README.md` for the fields and the metrics derived from
them. `-status 1s` prints periodic snapshots of the receive state, the per
stream metrics and the control plane counters.

Agent and gateway have independent receive budgets. A scenario that claims
cross-stream contention must put the competing payloads in one direction. The
main scenario uses bulk, slow and SSH response streams terminating at
the agent; committed scenario tests enforce this property.

`runcheck` validates a pilot from its scenario, workload records, both event
logs and whole-host CPU samples. It exits non-zero for absent connection
contention, failed operations, flow-control violations, implausible goodput or
sustained CPU pressure while preserving a JSON report with the reasons.
`labrun` applies those gates automatically, retries invalid attempts in new
immutable directories, and fingerprints every input so changed configurations
cannot be resumed or compared accidentally.

`analyze` reconstructs authorisation commitment, occupancy, queue-age,
blocked-time, residual-credit, window-stability, goodput and control-overhead
metrics. It writes aggregate JSON plus plot-ready task, stream and event-series
CSV, and reports median, IQR, p95 and a paired bootstrap confidence interval for
policy differences. Commitment `E_i = L_i - C_i` is the primary resource metric;
occupancy `B_i = R_i - C_i` is only the part of it that has already arrived.

## Security notes

- The gateway forwards to any address a client requests. Bind it to a private
  interface; it is a testbed component, not a hardened proxy.
- `-insecure` on the agent disables TLS verification and exists only for the
  containerised testbed. Prefer `-ca` with the generated certificate.
- The generated certificate under `.tls/` is for the testbed only.

## Scope

Out of scope by design: TUN based IP VPN, UDP proxying, NAT traversal, MTU
handling, gateway failover, stream migration, multipath, kernel changes, QUIC,
custom cryptography, application classification, DPI, machine learning,
user-defined priorities, new congestion control and wire compatibility with
HTTP/2 or QUIC.
