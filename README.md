# pipebus — a publish/subscribe broker over named pipes

`pipebus` is a small message broker written in C. Clients connect over Unix
**named pipes (FIFOs)**, subscribe to **topics**, and publish messages that the
broker fans out to every subscriber. It's a from-scratch look at how brokers
like MQTT or Redis pub/sub work at the plumbing level — process isolation, a
shared rendezvous channel, per-client delivery, and non-blocking I/O
multiplexing — without any networking stack in the way.

**Stack:** C11 · named pipes (FIFO) · `poll()` / non-blocking I/O · atomic
`PIPE_BUF` writes · signals

## How it works

```
  client A ─┐                         ┌─▶ inbox cli-A ─▶ client A
  client B ─┼─▶  registry FIFO  ─▶ broker ─▶ inbox cli-B ─▶ client B
  client C ─┘   (all requests)    (poll)  └─▶ inbox cli-C ─▶ client C
```

- **One registry FIFO for requests.** Every client writes its requests
  (`HELLO`, `SUB`, `PUB`, …) to a single well-known FIFO. Each request is one
  newline-terminated line kept under `PIPE_BUF`, so the kernel guarantees the
  write is atomic — many clients can share that one pipe and never interleave.
- **A private inbox FIFO per client.** On `HELLO` a client hands the broker the
  path to its own `cli-<pid>` FIFO. That's how the broker addresses individual
  subscribers when fanning a message out — dynamic per-client channels rather
  than a fixed pair of pipes.
- **`poll()` at the core.** The broker blocks in `poll()` on the registry; the
  client `poll()`s the keyboard and its inbox at once, so it can print incoming
  messages and take commands without threads.
- **FIFOs held `O_RDWR`.** A read-only FIFO with no writers signals EOF. Both
  the broker (on the registry) and each client (on its inbox) keep a write end
  open so the read end stays alive through idle gaps.
- **Fail-soft delivery.** Writing to a subscriber that has died raises `EPIPE`
  (with `SIGPIPE` ignored); the broker simply drops that client and moves on.

## Build

```bash
make
```

Produces `pipebus-broker` and `pipebus-client`.

## Try it

Terminal 1 — start the broker:

```bash
./pipebus-broker
```

Terminal 2 — a subscriber:

```bash
./pipebus-client
> sub news
```

Terminal 3 — a publisher:

```bash
./pipebus-client
> pub news markets are up today
```

Terminal 2 prints:

```
MSG news 48213 markets are up today
```

Subscribe to `*` to receive every topic. One-shot publish for scripts:
`./pipebus-client --pub news "hello"`.

Or just run the automated end-to-end check:

```bash
make demo
```

## Protocol

Newline-framed ASCII. Client → broker (to the registry), prefixed with the
sender id:

| Request | Meaning |
|---|---|
| `<id> HELLO <inbox-path>` | register; broker opens `<inbox-path>` to reach you |
| `<id> SUB <topic>` | subscribe (`*` = all topics) |
| `<id> UNSUB <topic>` | unsubscribe |
| `<id> PUB <topic> <text>` | publish to all subscribers of `<topic>` |
| `<id> PING` | liveness check → `INFO pong` |
| `<id> BYE` | unregister |

Broker → client (to that client's inbox):

| Message | Meaning |
|---|---|
| `MSG <topic> <from> <text>` | a delivered publication |
| `INFO <text>` | acks, pongs, notices |

## Files

- `broker.c` — the router: registry `poll()` loop, client table, topic fan-out.
- `client.c` — interactive client; multiplexes stdin and its inbox.
- `protocol.h` — shared wire format and paths.
- `scripts/demo.sh` — no-typing end-to-end smoke test.
- `Makefile` — `make`, `make demo`, `make clean`.

## License

MIT — see [LICENSE](LICENSE).
