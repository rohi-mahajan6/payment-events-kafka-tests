# payment-events-kafka-tests

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/readme/banner-dark.svg">
  <img src="docs/readme/banner-light.svg" alt="payment-events-kafka-tests. An event-driven payment pipeline and integration tests against real Kafka and Postgres in Testcontainers." width="100%">
</picture>

An event-driven payment pipeline (payment-initiated, ledger consumer on Postgres, payment-settled) and integration tests that run it against real Kafka and Postgres in Testcontainers. The tests send duplicate events, interleave accounts across partitions, feed in poison messages, stop the consumer in the middle of a batch, kill the consumer process with SIGKILL, and push 1,000 random events through to check that no money is lost or posted twice.

[![CI](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456345903)
[![Top language](https://img.shields.io/github/languages/top/rohi-mahajan6/payment-events-kafka-tests)](https://github.com/rohi-mahajan6/payment-events-kafka-tests)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Testcontainers](https://img.shields.io/badge/Testcontainers-291A3F?logo=testcontainers&logoColor=white)](https://testcontainers.com)
[![License: MIT](https://img.shields.io/github/license/rohi-mahajan6/payment-events-kafka-tests)](LICENSE)

![Failsafe report of the integration tests](docs/readme/report-integration.png)

Failsafe report for the 12 integration tests from a local `./mvnw verify` on 2026-12-19, rendered with `./mvnw surefire-report:failsafe-report-only`. The "Last Published" date is the plugin's fixed build timestamp, not the run date.

| Test | What it sends | Result in local runs |
|---|---|---|
| Idempotency | The same event twice, and two events each repeated between the other | 1 ledger entry and 1 payment-settled per event |
| Ordering per account | 10 accounts x 40 events, interleaved, over 6 partitions and 3 consumer threads | Every account's entries committed in sequence 1..40 |
| Retry then DLQ | Malformed JSON, and an event with a negative amount | Each delivered 3 times, then on `payment-initiated.DLT` with the exception in headers; the next event is posted |
| Consumer stopped mid-batch | 200 events, consumer stopped after about 60 | Stopped with 60 to 62 of 200 posted and 138 to 140 records uncommitted; after restart all 200 posted exactly once |
| Consumer process killed (SIGKILL) | 200 events to a consumer in a child JVM, killed after 60 were posted, then restarted | Killed with 60 to 63 of 200 posted and 137 to 140 records uncommitted; after restart all 200 posted exactly once |
| Crash after the ledger commit | 20 events, an exception after event 10's DB commit | Event 10 delivered twice, posted once, payment-settled sent once |
| Balance invariant | 1,000 random events over 25 accounts plus 47 redeliveries | 1,000 ledger entries; every balance equals its credits minus debits; 1,000 payment-settled |

Local runs: Windows 11, Docker, Java 17. In CI the same 37 tests pass on main ([CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456345903)), and the planted-defect branches below were run by manual dispatch.

Run locally (Java 17 and Docker running):

```bash
./mvnw verify
```

## Contents

- [Architecture](#architecture)
- [Design decisions](#design-decisions)
- [Planted defects](#planted-defects)
- [Quick start](#quick-start)
- [Run locally](#run-locally)
- [CI](#ci)
- [Test inventory](#test-inventory)
- [What I'd add next](#what-id-add-next)
- [License](#license--mit-see-license)

## Architecture

```mermaid
flowchart LR
    C[Client<br/>POST /payments] --> P[Payment service<br/>PaymentProducer]
    P -- "key = accountId" --> T1[[payment-initiated<br/>6 partitions]]
    T1 --> L[Ledger consumer<br/>3 threads, manual offset commit]
    L -- "1. one DB transaction" --> DB[(Postgres<br/>processed_events<br/>accounts<br/>ledger_entries)]
    L -- "2. after commit" --> T2[[payment-settled]]
    L -. "3. commit offset" .-> T1
    L -- "fails 3 times" --> DLT[[payment-initiated.DLT]]
```

One Spring Boot app with two parts:

- **Payment service** (`payment/`): `POST /payments` builds a `PaymentInitiated` event (event id, payment id, account, CREDIT or DEBIT, amount in minor units, currency, per-account sequence) and publishes it to `payment-initiated` with the account id as the key.
- **Ledger consumer** (`ledger/`): for each record, in this order: parse and validate; one Postgres transaction that stores the idempotency key, moves the balance and writes the ledger entry; publish `payment-settled` and mark it sent; commit the Kafka offset. A failing record is retried, then sent to the dead-letter topic.

## Design decisions

1. **The idempotency key is stored in Postgres, in the same transaction as the money.** `processed_events.event_id` is the primary key. The insert and the balance change commit together, so a redelivered event either finds its key and posts nothing, or the first attempt never committed and it posts now. The row also has a `settled_sent` flag: if the consumer crashed after the ledger commit but before `payment-settled` went out, the redelivery sends it then (the crash test checks this). There is still a window between publishing `payment-settled` and setting the flag, so `payment-settled` is at least once and keyed by event id for consumers to deduplicate. `ledger_entries` has no unique constraint on `event_id`; the key table is the only guard, which is what the `planted/no-idempotency-key` branch removes. A production schema should add that constraint as a second guard.
2. **The partition key is the account id.** All events of one account go to one partition, so one consumer thread handles them in order, while different accounts are processed in parallel. The ordering test checks both: every account's sequence is in order, and more than one partition and more than one consumer thread were used. The trade-off: ordering exists only per account; one busy account cannot be spread over threads; adding partitions later moves accounts to other partitions, which breaks ordering for events in flight at that moment.
3. **Retry 3 times, 200 ms apart, then the dead-letter topic.** Spring Kafka's `DefaultErrorHandler` with a `DeadLetterPublishingRecoverer`. The record goes to `payment-initiated.DLT` on the same partition number, with its original key, value and exception headers, and its offset is committed so the partition moves on. Records are read as plain strings and parsed in the listener, so malformed JSON takes the same path and reaches the dead-letter topic byte for byte. Retrying malformed JSON cannot succeed; it costs about 400 ms per poison record and holds up that partition, which is the price of one simple path for every kind of failure. The retry count lives in the consumer's memory: in one local run a rebalance moved a record being retried to another consumer thread and it was delivered 5 times instead of 3. The tests now wait for the consumer group to settle before sending.
4. **The offset is committed only after the database write.** `enable-auto-commit: false`, `ack-mode: manual_immediate`, and `immediate-stop: true` (on stop, finish the current record; records fetched but not processed are not committed, so they come again after a restart). The stop test and the SIGKILL test show this: 137 to 140 records were uncommitted when the consumer went away, and none were lost. Turning auto-commit on instead (the planted branch) is also safe in this consumer, which is why no test catches it. Kafka's auto-commit runs inside `poll()` and commits the position after the last batch that poll handed out. Spring Kafka processes every record of a batch on the polling thread before it polls again, so by the time a position is committed, every record before it is already in the ledger. An in-process stop cannot show a problem, and neither can SIGKILL, because the committed offset is never ahead of the ledger. Auto-commit becomes a loss as soon as anything finishes after the listener returns (a worker thread, an async DB call); then the next poll commits records that were never written, and only a real kill shows it, because a normal shutdown lets the work finish.
5. **Testcontainers for tests, docker-compose for manual runs.** The tests start their own pinned Kafka (`apache/kafka:3.9.2`) and Postgres (`postgres:17.12-alpine`) once per run, so every run starts empty and CI needs nothing but Docker. Each test class gets its own topics and consumer group (a topic suffix) and its own account ids. `docker-compose.yml` is only for running the app by hand; tests never depend on it.

## Planted defects

Each branch is one commit off main that breaks one thing on purpose. Results are from local runs of `./mvnw verify` on each branch.

| Branch | Change | Tests that fail locally | CI run |
|---|---|---|---|
| `planted/no-idempotency-key` | The ledger still writes the idempotency key but no longer checks it | 6 of 37: both `IdempotencyIT` tests (2 ledger entries for one event), `ConsumerCrashIT` crash after the ledger commit (event 10 posted twice), `BalanceInvariantIT` (1,047 entries instead of 1,000), and 2 duplicate tests in `LedgerServiceTest` | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456597149): failed, 2 of 25 unit and 4 of 12 integration tests |
| `planted/auto-commit-before-db` | Kafka auto-commit on, manual offset commits removed | None: all 37 pass, `RealProcessKillIT` included. Not caught, see below | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456577540): passed, 25 unit and 12 integration; expected, since this defect is not caught |
| `planted/missing-dlq` | Error handler without the dead-letter recoverer: after 3 attempts the record is logged and skipped | 2 of 37: both `PoisonMessageIT` tests (0 records on the dead-letter topic; the poison record was still delivered 3 times and the next event posted) | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456587713): failed, 2 of 12 integration tests |

**`planted/auto-commit-before-db` is not caught, not even by a real process kill.** The first version of this change only set `enable-auto-commit: true`; Spring Kafka refused to start the listener ("Consumer cannot be configured for auto commit for ackMode MANUAL_IMMEDIATE"), so every integration test failed on startup, which proves nothing about the tests. The branch therefore also removes the manual offset commit. With that, all tests pass:

- In-process stop (`ConsumerCrashIT`): stopped with 61 of 200 posted and all 200 records still uncommitted; after the restart everything was delivered again and the idempotency key skipped the 61.
- SIGKILL of the consumer process (`RealProcessKillIT`, auto-commit every 100 ms, 20 ms per record): in 3 runs the process was killed with 61, 62 and 66 events posted and 155, 160 and 184 records uncommitted. The broker had committed fewer records than the ledger had posted every time, and after the restart all 200 were posted exactly once, 0 lost.

The reason is in how Kafka's auto-commit works with this consumer; see design decision 4. Auto-commit loses money when processing continues after the listener returns. To check that the kill test sees it, I ran a variant locally that is not on any branch: auto-commit plus a listener that hands each record to a worker thread. `RealProcessKillIT` failed with the process killed at 60 of 200 posted and 0 records uncommitted, and after the restart 140 events were lost. That variant also breaks retries, the dead-letter topic and ordering across threads, so 6 of the 12 integration tests fail on it.

## Quick start

The first command from [Run locally](#run-locally), with the output I got on a local run (Docker running, images already pulled).

1. Run the unit and integration tests.

   ```bash
   ./mvnw verify
   ```

   The unit tests report 25 run and 0 failed, the integration tests end with `Tests run: 12, Failures: 0, Errors: 0, Skipped: 0`, and the build ends with `BUILD SUCCESS`. About 1 minute 40 seconds here.

## Run locally

Everything (Docker must be running; the first run downloads the two images):

```bash
./mvnw verify                      # unit and integration tests
./mvnw test                        # unit tests only, no Docker
./mvnw verify -DskipUnitTests      # integration tests only
```

The app by hand:

```bash
docker compose up -d
./mvnw spring-boot:run
curl -X POST localhost:8080/payments -H 'Content-Type: application/json' \
  -d '{"accountId":"acc-1","direction":"CREDIT","amountMinor":12500,"currency":"EUR"}'
curl localhost:8080/accounts/acc-1
```

Every dependency version comes from the pinned Spring Boot parent `3.5.16`: Spring Kafka 3.3.16, kafka-clients 3.9.2, Testcontainers 1.21.4, Awaitility 4.2.2, Flyway 11.7.2, PostgreSQL JDBC 42.7.11. Maven 3.10.3 through the wrapper.

## CI

`.github/workflows/ci.yml` runs on push to main, pull requests and manual dispatch, with `permissions: contents: read`, job timeouts and one run per branch at a time.

- **Unit tests**: `./mvnw test`, no Docker.
- **Integration tests**: `./mvnw verify -DskipUnitTests`; Testcontainers uses the runner's Docker.

Each job writes its test counts to the job summary (also when tests fail) and fails if 0 tests ran; the JUnit reports and the full application logs are uploaded as artifacts.

CI runs:

| Branch | Commit | Trigger | Result | Run |
|---|---|---|---|---|
| main | `0cb29b8` | push | Passed: 25 unit, 12 integration | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456345903) |
| planted/no-idempotency-key | `4441eb6` | workflow_dispatch | Failed as intended: 2 of 25 unit, 4 of 12 integration | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456597149) |
| planted/missing-dlq | `c929dc2` | workflow_dispatch | Failed as intended: 2 of 12 integration | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456587713) |
| planted/auto-commit-before-db | `ff98b04` | workflow_dispatch | Passed: 25 unit, 12 integration. Expected: the defect is not caught (see Planted defects) | [CI run](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456577540) |

![GitHub Actions page of the green CI run on main](docs/readme/ci-run-main.png)

The public page of [run 50456935421](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456935421) on `main`, commit `0ade5e2`: both jobs green.

![GitHub Actions page of the failing CI run on planted/no-idempotency-key](docs/readme/ci-run-planted.png)

The public page of [run 50456597149](https://github.com/rohi-mahajan6/payment-events-kafka-tests/actions/runs/50456597149) on `planted/no-idempotency-key`, commit `4441eb6`: both jobs fail, as intended.

## Test inventory

37 tests: 25 unit, 12 integration.

| Class | Tests | What it covers |
|---|---:|---|
| `EventCodecTest` | 17 | JSON round trip, unknown fields ignored, malformed JSON, missing amount, each invalid field value, CREDIT and DEBIT signs |
| `LedgerServiceTest` | 4 | key stored before the balance moves, duplicate with and without payment-settled sent |
| `LedgerConsumerTest` | 4 | offset committed last, duplicates acknowledged without publishing, malformed record never acknowledged, failed publish leaves the event unmarked |
| `HappyPathIT` | 2 | `POST /payments` to one ledger row and one payment-settled, unknown account is 404 |
| `IdempotencyIT` | 2 | same event twice; duplicates between other events |
| `OrderingIT` | 2 | per-account order across 6 partitions and 3 threads; one partition per account |
| `PoisonMessageIT` | 2 | malformed JSON and a negative amount: 3 deliveries, dead-letter topic, next event posted |
| `ConsumerCrashIT` | 2 | consumer stopped mid-batch and restarted; exception after the ledger commit |
| `BalanceInvariantIT` | 1 | 1,000 random events and 47 redeliveries over 25 accounts |
| `RealProcessKillIT` | 1 | the consumer as a child JVM (`LedgerProcessMain`), killed with SIGKILL after 60 of 200 events and restarted: 0 lost, 0 posted twice |

## What I'd add next

- A unique constraint on `ledger_entries.event_id` as a second guard, and an overdraft rule (balances can go negative today).
- Non-retryable classification for malformed and invalid events, so they go to the dead-letter topic on the first failure and only transient errors are retried.
- A transactional outbox for `payment-settled`, to close the window where it can be sent twice.

An aside on the auto-commit branch: I measured a variant locally where auto-commit is on and the listener hands each record to a worker thread and returns. `RealProcessKillIT` fails on it, with 140 of 200 events lost after the kill, but 6 of the 12 integration tests fail, because retries, the dead-letter topic and the thread check break too. That is a broader defect than auto-commit alone, so it is not a planted branch.

## License — MIT. See LICENSE.
