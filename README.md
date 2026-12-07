# Click tracking service

A service for `saas-example.com` that tracks link clicks in messages (email, SMS and similar). A message contains a link like `https://saas-example.com/click?account=…&contact=…&link=…`. When a recipient clicks it, the service records the click and immediately redirects the browser to the real target.

```
 browser ──▶ HAProxy ──▶ tracker ×N ──▶ RabbitMQ ──▶ worker ──▶ ClickHouse
```

## 1. Overview

**What it does.** `GET /click` checks the request, decodes the target link, answers `302` and puts one click event into a queue. Events are stored in ClickHouse for later analysis: clicks per account, per channel, per period.

**Approach.** The redirect is the product; the record is a side effect. So the user never waits for a queue or a database: the tracker puts the event into a small in-memory buffer and answers at once. A second program, the worker, moves events from RabbitMQ into ClickHouse. A broker or database outage therefore never breaks a redirect.

**Stack and why**

| Part | Choice | Why |
|---|---|---|
| Language | Go, standard `net/http` | one static binary, cheap concurrency; one small endpoint needs no framework |
| Queue | RabbitMQ | absorbs bursts (most clicks arrive within hours of a campaign) and lets the database be down without losing clicks |
| Storage | ClickHouse | data is only appended and ordered by time, hundreds of millions of rows; fast queries per account and period |
| Entry point and process manager | HAProxy and systemd | the production platform has no Docker or Kubernetes; two small programs do not need them |
| Local run | Docker Compose | the same stack on a laptop with one command; not used in production |

**Two programs.** `tracker` runs in several copies behind HAProxy and must survive a ClickHouse outage, so it has no database driver. `worker` is a single consumer. They talk only through RabbitMQ and can be restarted and deployed independently.

**Code layout.** The code has three layers:
* the core (`click`): what a click is;
* use cases (`app/tracking`, `app/ingest`): what we do with a click;
* adapters (`adapter/in`, `adapter/out`): the connections to the outside world (HTTP, queue, database, log).

The core knows nothing about RabbitMQ or ClickHouse. That is why a storage failure cannot break the redirect, and why this is easy to check with tests that use fake storage.

## 2. How to run

Requirements: Go (the version required by `go.mod`; if yours differs, Go downloads the right compiler by itself) and Docker with Compose.

### Run with Docker (recommended)

This is a local run, for trying the service on your computer. `make up` does the following:
* builds two images, tracker and worker, from this repository;
* downloads the ready-made RabbitMQ 3.13 and ClickHouse 25.8 images;
* starts four containers and waits until they are healthy;
* keeps the data in Docker volumes.

```sh
make up      # builds both images, starts RabbitMQ, ClickHouse, tracker, worker; waits until healthy
make logs    # follow tracker and worker logs
make down    # stop (data stays in volumes); make clean-volumes also deletes the data
```

Ports are bound to `127.0.0.1`: tracker `8080`, RabbitMQ management UI `15672` (`guest`/`guest`). If a port is taken: `TRACKER_HOST_PORT=18080 RABBITMQ_UI_HOST_PORT=15673 make up`.

**Check by hand.** Send a click (the link is `https://some-business.com/my-awesome-product`, base64-encoded). The answer must be `302` with that address in `Location`. Then look at the stored row.

```sh
curl -i "http://127.0.0.1:8080/click?account=a1&contact=c1&ch=email&link=aHR0cHM6Ly9zb21lLWJ1c2luZXNzLmNvbS9teS1hd2Vzb21lLXByb2R1Y3Q"
docker compose exec clickhouse clickhouse-client -q "SELECT * FROM clicks FINAL ORDER BY occurred_at DESC LIMIT 5 FORMAT Vertical"
```

### Run without Docker

The programs run directly on your machine. RabbitMQ and ClickHouse must then be running separately; without a broker the tracker only writes clicks to its log.

```sh
make build           # binaries in bin/
make run-tracker     # without TRACKER_RABBITMQ_URL clicks are only written to the log
```

With a broker and a database running locally:

```sh
export TRACKER_RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672/
export WORKER_RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672/
make run-tracker &   # :8080
make run-worker      # creates the `clicks` table at start
```

### Tests

`make test` runs the unit tests; the other targets are listed in the `Makefile`. Integration tests need real RabbitMQ and ClickHouse:

```sh
docker run -d --name click-test-rabbit --user 999:999 -p 127.0.0.1:5673:5672 rabbitmq:3.13
docker run -d --name click-test-ch -p 127.0.0.1:19000:9000 -e CLICKHOUSE_SKIP_USER_SETUP=1 clickhouse/clickhouse-server:25.8
TRACKER_TEST_RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5673/ TRACKER_TEST_CLICKHOUSE_ADDR=127.0.0.1:19000 make test-integration
```

### Configuration

All settings are environment variables. The same program runs everywhere without code changes, and systemd and Compose set variables natively. Values are checked at start: a wrong value stops the program with a message that names the variable. Passwords and the broker URL are never written to the log.

| Variable | Default | Meaning |
|---|---|---|
| `TRACKER_ADDR` | `:8080` | listen address |
| `TRACKER_RABBITMQ_URL` | empty | broker URL; empty means "write clicks to the log" (development) |
| `TRACKER_BUFFER_SIZE` | `10000` | clicks held in memory while the broker is slow |
| `TRACKER_DRAIN_DELAY` | `5s` | how long to keep serving after `/readyz` turns 503 |
| `TRACKER_SHUTDOWN_TIMEOUT` | `15s` | time for running requests and for the final buffer flush |
| `WORKER_RABBITMQ_URL` | required | broker URL |
| `TRACKER_RABBITMQ_QUEUE`, `WORKER_RABBITMQ_QUEUE` | `clicks` | queue name |
| `WORKER_CLICKHOUSE_ADDR` | `127.0.0.1:9000` | ClickHouse address |
| `WORKER_CLICKHOUSE_DATABASE`, `WORKER_CLICKHOUSE_USER`, `WORKER_CLICKHOUSE_PASSWORD` | `default`, `default`, empty | ClickHouse credentials |
| `WORKER_BATCH_SIZE` | `5000` | clicks per insert (maximum 30000) |
| `WORKER_FLUSH_INTERVAL` | `2s` | longest wait before a partial batch is inserted |
| `WORKER_SHUTDOWN_TIMEOUT` | `15s` | time to finish the current batch on `SIGTERM` |

## 3. The link and its fields

The contract agreed with the other developer is `GET /click?account={accountId}&contact={contactId}&link={base64TargetLink}`. We added two optional fields, `ch` and `msg`. The service works with only the three agreed fields.

| Field | Required | Why it exists | Rules |
|---|---|---|---|
| `account` | yes | the organisation (shop) that sent the message; every report is per account | `[A-Za-z0-9_-]{1,64}` |
| `contact` | yes | the recipient the message was sent **to** (a forwarded email may be clicked by someone else) | `[A-Za-z0-9_-]{1,64}` |
| `link` | yes | where to redirect | base64 of an `http`/`https` URL with a host, no credentials, at most 2048 bytes |
| `ch` | no | channel (`email`, `sms`, …): the same link goes out over several channels, and without this field channels cannot be compared | lower-cased, `[a-z0-9_-]{1,32}`; stored as `unknown` when absent |
| `msg` | no | message id: clicks per message or campaign, not only per contact | `[A-Za-z0-9_-]{1,64}` |

Further changes to the contract that I propose are in section 7.

### Why we check the input strictly
* The tracker is public: the data comes from outside and cannot be trusted.
* Identifiers may contain only letters, digits, `_` and `-`, and have a limited length.
* A repeated parameter is rejected, because it is unclear which value to use.
* `link` may be in the standard or the URL-safe base64 alphabet, with or without the trailing `=`. A broken or unclear value is rejected.

### Response codes
* **`302`** is the success answer. It carries two headers:
  * `Location`: the decoded target address, where the browser goes;
  * `Cache-Control: no-store`: tells browsers and proxies not to cache the answer, so every click reaches us.
* **Why `302` and not `301`.** `301` means "moved permanently": the browser remembers it and the next click would skip us and go straight to the target.
* **`400`** is the answer for a broken required field or link. A warning with the truncated query goes to the log. There is no fallback page, because a link we cannot decode has nowhere to go.
* **A broken optional field** is ignored with a warning; it never rejects the click.

### Known limitation
`HEAD` requests are answered like `GET` and recorded as clicks. Marking them as bots is planned (section 7).

## 4. Components

### Core: `click`
* **What.** The `Click` event and two interfaces: `Recorder` (record one click) and `Store` (save a batch of clicks).
* **Why.** The rest of the code depends on these small interfaces, not on RabbitMQ or ClickHouse. Storage can be replaced, and every use case is tested with fakes.
* **How.** Each click gets a UUIDv7 `event_id` (it grows with time, so it is good for indexes, and it is also the key for removing duplicates later) and a UTC timestamp.

### Link parsing: `app/link` (helper package)
* **What.** Turns the `link` parameter into a checked URL.
* **Why.** It is the main untrusted input, and a mistake here is a security problem: an open redirect, credentials inside URLs, huge values.
* **How.** Decodes base64 in both alphabets, parses the URL and applies the rules from section 3. It is covered by table tests and fuzz tests.

### Use case: `app/tracking`
* **What.** Decode the target, record the click, return where to redirect.
* **Why.** One business rule lives here, in one place: a recording failure never breaks the redirect.
* **How.**
  * An invalid link records nothing and returns an error, which the HTTP layer turns into `400`.
  * Otherwise the click is built (an empty channel becomes `unknown`, the host is lower-cased) and passed to the recorder with a context that survives the browser dropping the connection right after the redirect.
  * A failure of the recorder or of the id generator is logged and ignored.

### Inbound adapter: HTTP handler
* **What.** `GET /click`, and two health endpoints: `/healthz` (the process is alive) and `/readyz` (ready for traffic; answers `503` during shutdown).
* **Why.** Limits belong at the edge: `User-Agent` is cut to 512 bytes and `Referer` to 2048 (never in the middle of a UTF-8 character), headers are limited to 16 KiB, and the server has read, write and idle timeouts against slow clients.
* **How.** Plain `net/http` with routes per method. It turns use case errors into status codes. `/readyz` deliberately does not depend on RabbitMQ or ClickHouse: if the broker is down, the tracker should keep redirecting and not be taken out of rotation.

### Outbound adapter: publishing to RabbitMQ
* **What.** A buffered publisher that sends clicks in batches and waits for the broker's confirmation.
* **Why.** Sending one click per round trip is slow, and a lost click is lost data.
* **How.**
  * `Record` only puts the click into a buffer of 10,000 clicks, so the redirect never waits.
  * A background goroutine publishes batches (up to 500 clicks or 50 ms) to a durable queue with persistent messages. It waits for **publisher confirms**: a click counts as accepted only after the broker has stored it on disk. `MessageId` is the `event_id`.
  * **At least once** means every message is delivered one or more times. Exactly once is not possible between a broker and a database, so duplicates may appear, and ClickHouse removes them later.
* **Failures.**
  * RabbitMQ is slow or down briefly: the batch is retried with growing pauses (0.5 s up to 10 s); while the buffer has room, nothing is lost.
  * An outage longer than the buffer lasts: new clicks are dropped and logged; redirects keep working.
  * `kill -9` of the tracker loses what is in memory at that moment (at most the buffer plus one batch).

### Inbound adapter: queue consumer
* **What.** Reads the queue in batches for the worker.
* **Why.** ClickHouse wants a few large inserts, and a message may leave the queue only after it is safely stored.
* **How.** Collects up to 5000 messages or waits 2 s, and acknowledges them only after the store confirms the write. A message that cannot be used (bad JSON, wrong type, missing fields) is logged with a preview of its body and rejected without returning to the queue, so it cannot block the others. If the connection drops, it reconnects with growing pauses.

### Use case: `app/ingest`
* **What.** The worker loop: receive a batch, save it, acknowledge it.
* **Why.** "Acknowledge only after saving" is the guarantee that nothing is lost between the queue and the database.
* **How.**
  * If saving fails, the same batch is retried with growing pauses and is not acknowledged, so the messages stay in RabbitMQ. The worker does not crash.
  * After a minute of failures every retry is logged at error level, so a stuck worker is visible.
  * If the acknowledgement itself fails, the broker delivers the batch again, and the duplicate is harmless.

### Outbound adapter: ClickHouse
* **What.** Batch insert into the `clicks` table, which the worker creates at start.
* **Why ClickHouse.** MySQL, Mongo and Elasticsearch are made for other tasks (transactions, documents, text search). ClickHouse is made for a large number of rows that are only appended, and for analytics over them, which is exactly this case.
* **How.**
  * The `ReplacingMergeTree` table is ordered by `(account_id, occurred_at, event_id)`. Queries per account and period read a narrow range. Rows with the same key collapse during background merges, which is how the duplicates from "at least once" disappear. `event_id` is last, so two different clicks in the same millisecond are both kept.
  * Partitions are monthly and rows expire after 24 months (TTL). Old data is removed by dropping a whole partition, and storage stays bounded. The 24 months are a guess for the product owner to confirm.
  * A row stores: `event_id`, `occurred_at`, `account_id`, `contact_id`, `channel`, `message_id`, `target_url`, `target_host`, `user_agent`, `referer` and `inserted_at`. The client IP is not stored. The target URL may contain personal data (see section 7).
  * Until merges have run, exact counts use `FINAL` (or `uniqExact(event_id)`).
* **Failure.** If ClickHouse is down, the worker retries without acknowledging; after recovery there is up to about 10 s of extra delay.

### Configuration and graceful shutdown
* **What.** Settings from the environment, and a stop sequence that loses nothing.
* **Why.** Restarts and deployments should be invisible to users.
* **How.** On `SIGTERM` the tracker:
  1. answers `503` on `/readyz` but keeps serving; HAProxy notices within about 2 s and stops sending traffic;
  2. waits `TRACKER_DRAIN_DELAY` (5 s), then lets running requests finish (up to 15 s);
  3. only then flushes the buffer to RabbitMQ (up to 15 s). If the broker is still down at the timeout, the unsent clicks are counted, logged, and the exit code is 1.

  The worker finishes its current batch; if it cannot within its timeout, it exits with code 1 and the messages return to the queue. The process manager must wait longer than all of this: 40 s for the tracker and 30 s for the worker. Docker's default of 10 s killed the tracker, so Compose sets it explicitly.

### Deployment: HAProxy and systemd
* **What.** Production files in `deploy/` (see [`deploy/README.md`](deploy/README.md)).
* **Why.** The production servers run HAProxy and systemd, so the service is shipped as plain binaries plus these files.
* **How.**
  * HAProxy accepts HTTPS (it decrypts it; the certificates are handled separately) and passes requests to the tracker copies. Only `/click` is reachable from outside; everything else answers `404`.
  * It spreads requests over three tracker copies, checks `/readyz` every second, and retries a request on another copy if one just went away.
  * systemd runs a template `click-tracker@N` (ports `808N`) and one `click-worker`, with restart on failure, resource limits and a restricted sandbox.
  * Update one copy at a time. With three copies behind HAProxy, a `SIGTERM` of one tracker under load (322,060 requests over 14 s) produced no errors.

### Local stack: Docker Compose
* **What.** `compose.yaml` and a small `Dockerfile` (a static binary in a non-root image; one recipe for both programs).
* **Why.** One command lets a reviewer run everything.
* **How.** Health checks and `depends_on: service_healthy` start the parts in the right order; ports are bound to `127.0.0.1`. It is for local use only.

### CI pipeline
* **What.** `.github/workflows/ci.yml` (GitHub Actions).
* **Why.** A regression should be caught before a merge.
* **How.** These jobs run in parallel:
  * lint (gofmt, vet, staticcheck, revive, gosec, golangci-lint);
  * unit tests with the race detector and shuffled order;
  * integration tests against real RabbitMQ and ClickHouse;
  * `govulncheck` (known vulnerabilities in dependencies);
  * a build job (binaries, images, Compose and HAProxy config checks);
  * a short fuzz run.

  Actions are pinned by commit hash and the token is read-only. The workflow was checked with `actionlint` and by running every command locally; it has not run on GitHub itself.

### Testing
* Unit tests with fakes for use cases and adapters (run with `-race -shuffle=on`).
* Integration tests with real RabbitMQ and ClickHouse.
* Fuzzing for the two places that take untrusted input: the link parser and header truncation.
* I also broke key guarantees on purpose (acknowledging before saving, acknowledging an empty batch, showing the broker URL in an error, and others) to confirm that a test fails each time.

## 5. Does it fit the load?

10 million messages a day at a 3–5% click rate is 300–500 thousand clicks a day: about 3–6 clicks per second on average. Even if most of a campaign arrives within a couple of hours, peaks stay in the hundreds or low thousands per second (an estimate). Measured locally with real RabbitMQ and ClickHouse (not on production hardware):

* one tracker publishes about 17,000 clicks/s to RabbitMQ in batches of 500, and three trackers behind HAProxy served about 23,000 requests/s;
* 30,000 clicks through tracker and worker: 30,000 unique rows, queue empty;
* RabbitMQ stopped for about 8 s under load, then started: all 2,000 clicks arrived;
* ClickHouse stopped for about 4 s under load: all clicks arrived, no duplicates;
* worker `SIGTERM` and `kill -9` under load: no clicks lost;
* with the broker down, `SIGTERM` of the tracker holding 300 buffered clicks: it exits with code 1 and logs `300 clicks lost`;
* at a burst of 30,000 requests/s one tracker drops clicks once its buffer is full (redirects stay `302`): this is the limit of one copy, so run more copies.

Storage is about 0.5 KB per click before compression (an estimate), roughly 250 MB a day raw, and ClickHouse compresses this well. The headroom is large, so one ClickHouse node and one worker are enough.

## 6. Assumptions

* `contact` is the recipient the message was sent to, not necessarily the person who clicked.
* `account` and `contact` are opaque ids of up to 64 characters from `[A-Za-z0-9_-]`; the pattern is one constant that is easy to change.
* Delivery and open tracking happen elsewhere; this service sees only clicks. Every request is one event, even if the same contact clicks many times.
* Keeping data for 24 months is a guess.
* The target URL is stored as received and may contain personal data (for example an email in a query string).
* The client IP is not stored. Whether Cloudflare or another CDN stands in front of HAProxy decides where geography and the real client address could come from; to be confirmed.

## 7. What I'd do with two more weeks

### Changes to the link contract

1. **`sig`: a signature in the link.**
   * *What.* A check code. The sender computes it from `account`, `contact`, `link`, `ch` and `msg` and a secret key that only the sender and our service know, and adds it to the link as `sig`. Our service computes the same code and compares; if it differs, the answer is `400`.
   * *Why.* Without it the service is an **open redirect**: anyone can build `…/click?link=<any site>` on our domain and use it in phishing messages, and people trust our domain. A signature makes forged links useless.
   * *How.* Agree the secret and its rotation with the other developer; add a check behind a config flag, off by default, so old links keep working during the rollout. Until then, limit the allowed target hosts per account at the edge.
2. **`link` in base64url without padding.** Standard base64 contains `+`, `/` and `=`, which must be percent-encoded in a URL and break easily. Both forms are accepted today; the sender should switch.
3. **`pid` (campaign or product id).** Allows analytics per product. Cost: one more id.
4. **A short link id (`/c/AbC123`) instead of the long query.** Shorter SMS, parameters hidden, easy to revoke. It needs a store to look the id up, so it is a bigger change.

### Other work, in priority order

1. **Disk fallback for long broker outages.** Today, if RabbitMQ is down longer than the buffer lasts, new clicks are dropped. Plan: write them to files on disk (append-only, with `fsync`, with a size limit), and send them when the broker returns. About two days with tests. Effect: no loss during outages of hours.
2. **Metrics on a separate port (Prometheus).** Requests by result, clicks dropped by reason, buffer length, batch durations, time of the last successful save. Effect: exact loss accounting (the main log samples repeated lines) and alerts.
3. **Bots and prefetchers.** Mark requests as bots (`is_bot`) from the User-Agent; `HEAD` requests and mail-security scanners are not human clicks. Mark them, do not drop them, so both views stay possible.
4. **Geography.** Country (and city if available) per click, from interchangeable sources: none, Cloudflare headers, or a local MaxMind database. Effect: regional reports without storing the IP.
5. **Dead-letter queue.** A separate queue for messages that cannot be processed. Today such a message is only logged and thrown away; there, it would be kept, so it can be inspected, the cause fixed, and the message sent again. It would also catch a batch that keeps failing, which today blocks the worker and is visible only in the error log.
6. **Schema migrations and a replicated broker.** Today the worker creates the table with "create if it does not exist", which cannot change an existing table (for example to add a column); that is done by hand. Migrations are numbered change scripts applied automatically and in order. For the broker: quorum queues on a RabbitMQ cluster, so that no single machine is a point of failure.
7. **Load and endurance tests in CI**, and measuring the real limit of one tracker copy on the target hardware.
8. **Security.** TLS to RabbitMQ and ClickHouse, non-default users with minimal rights, scanning Docker images for known vulnerabilities, automatic dependency updates.
9. **Privacy.** The target URL may contain an email or a name, and laws such as GDPR let a person demand deletion of their data. So: decide how long we keep data, be able to delete all clicks of one contact (`contact_id`) on request, and optionally store the target URL without the part after `?`.
10. **Parse the User-Agent** (device, OS, browser) in the worker, off the hot path.

Later, if needed: replication and sharding of ClickHouse by `account_id`, an OpenAPI description of the endpoint, and a Redis layer for short links or rate limiting.
