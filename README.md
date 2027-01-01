# queue_nats

The jobs of BinX's [queue](https://github.com/binx-packages/queue) package, kept in [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream), written in BinX.

```sh
binx add github.com/binx-packages/queue
binx add github.com/binx-packages/queue-nats
```

```
import queue
import queue_nats

fn send_receipt(j: queue.Job) -> ! {
  print("receipt for order {j.payload}")
}

fn main() -> ! {
  let s = queue_nats.on_nats("nats://127.0.0.1:4222")?

  queue.push(s, queue.job("send_receipt", "1043").on_queue("emails"))?

  queue.worker(s)
    .handle("send_receipt", send_receipt)
    .serve("emails", 4)
    .run()
}
```

JetStream is the persistence layer of NATS: messages on disk, replicated across a cluster, each work-queue message given to one worker and sent again if it isn't acknowledged. If your services already talk over NATS, your jobs can live there too, with nothing else to run. Your job code is the same as on any other store.

## Contents

- [Making the store](#making-the-store)
- [What works, and what JetStream can't do](#what-works-and-what-jetstream-cant-do)
- [How it keeps jobs](#how-it-keeps-jobs)
- [Compared with other NATS job queues](#compared-with-other-nats-job-queues)
- [Tests](#tests)
- [License](#license)

## Making the store

| | |
|---|---|
| `queue_nats.on_nats(url)?` | The store on the server at `url` (as the [nats](https://github.com/binx-packages/nats) package reads it: `nats://host:port`, `tls://`, a user and password, a token, an NKey or a `.creds` file), in the stream `binx_jobs`, made if it isn't there. The connection opens at once, so a server that's down fails here. `store.close()` gives back the jobs its workers still hold (at once, their tries counted) and closes it. |
| `queue_nats.on_nats_with(url, stream)?` | The same, in a stream of your own: several apps on one server, or tests. |

Stream and queue names have letters, digits, `-` and `_` (up to 200): they're parts of subjects and consumer names. Another name fails with Invalid, before anything is sent.

Workers in the program that pushed a job are woken at once; workers in other programs see it on their timer (`poll_every`, every second by default).

## What works, and what JetStream can't do

JetStream keeps messages, not a table of jobs: it can't look one up by the queue's id, or list them. So this store passes [`queue.check_broker`](https://github.com/binx-packages/queue#stores-on-a-message-broker), the checks for stores on a message broker, rather than `check_store`.

**Works as on any store:** pushing (one job or many, each stored by JetStream before `push` returns), delays and `at` times of any length, time limits (a job held past its limit is given back to another worker), retries with backoff (the attempt count, errors and meta carried along), jobs that fail for good, `touch`, `queue.counts` (for every program using the stream, from its subjects and consumers), `queue.clear`, and everything built on these: chains, workflows, schedules and the dashboard's counts.

**Not kept:** priorities (a consumer hands out messages in the order they were stored) and progress messages.

**Needs a coordinator** (`store.with_coord(...)`, borrowing a Redis or PostgreSQL store's `coord`): unique jobs, rate limits, batches and running on one server only. (NATS's key-value store could hold them; a coordinator on it is planned.)

**Answers Unavailable:** `queue.find`, `queue.list`, and retrying, cancelling or deleting one job by id (`queue.retry`, `queue.cancel`, `queue.delete`). Dead jobs wait on the subject `<stream>.dead.<queue>`, where `queue.counts` counts them, `queue.clear(s, name, "dead")` empties it, and the `nats` CLI can read them.

## How it keeps jobs

| The queue | In JetStream |
|---|---|
| Everything | One work-queue stream (`binx_jobs` by default), on disk: a message is removed once a worker acknowledges it |
| A queue | Three subjects: `<stream>.jobs.<queue>` (ready), `<stream>.later.<queue>` (waiting for their time), `<stream>.dead.<queue>` (failed for good); and two durable pull consumers, `jobs_<queue>` and `later_<queue>` |
| A job | A message whose body is JSON: the job's kind, payload, options and meta, its own id, and the attempts before this message |
| Delay, or a time to run at | Published on the `later` subject. Each claim moves the waiting jobs whose time has come to the `jobs` subject, and tells JetStream to bring the others back when it does (a negative acknowledgement with that delay) |
| Taking a job | A pull fetch on `jobs_<queue>`; the attempt is the body's count plus JetStream's delivery count for the message |
| A job's time limit | JetStream waits 30 seconds for an acknowledgement; while a worker holds a job, the store tells it "still working" every 10 seconds (and on `touch`). Past the job's own limit, `rescue` (run by workers) gives it back: JetStream sends it again at once, its try counted |
| Done | The message is acknowledged, and waits for the server to record it |
| Tried again later | Published again with the new count, errors and delay; then the old one is acknowledged |
| Failed for good | Published on the `dead` subject with its last error |
| A program that stops without closing its store | JetStream sends its jobs again 30 seconds later; past their tries, they go to the dead subject, and what waits for them (a sequence, a batch) goes on |
| A body that isn't a job | Moved to the dead subject as it is |

Finished jobs aren't kept (`prune` has nothing to do).

JetStream gives each message at least once. A job whose worker passes its time limit can run twice: as on every queue, a job should be safe to run again (or be unique through a coordinator).

## Compared with other NATS job queues

Laravel has no NATS queue built in. In Go and Rust, jobs on NATS are usually written by hand on the official clients (nats.go, async-nats): a pull consumer and a loop. This store is that loop, finished:

| | nats.go / async-nats, by hand | queue_nats |
|---|---|---|
| Delays | Not built in before NATS 2.12's scheduled messages | Any length, on NATS 2.10 to 2.12 |
| Retries | The consumer's max deliveries and backoff, the same for every job | `tries` and backoff per job, attempt count and errors kept across retries |
| Failed jobs | Max-deliveries advisories, to consume yourself | The `dead` subject, with the last error |
| Long jobs | `InProgress()` calls you remember to make | A heartbeat for every job held |
| A stuck worker | Redelivered after the consumer's ack wait | Given back after the job's own time limit |
| Workers, chains, schedules, a dashboard | Yours to write | The queue package's |

## Tests

```sh
./test.sh          # starts NATS 2.12 with JetStream in Docker, runs the tests with 100% coverage
./test.sh --all    # 2.10, 2.11 and 2.12
```

The tests run `queue.check_broker` against a real server, two stores sharing a queue (every job runs once), a job held past JetStream's 30 seconds by the heartbeat, a store closed with a job in hand, delays, odd messages and names, a stream refused or deleted, and a server that's down.

## License

[Apache License 2.0](LICENSE).
