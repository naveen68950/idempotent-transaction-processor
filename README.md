# Idempotent Background Transaction Processing Service

A resilient, asynchronous financial transaction processing service built with **Java 17** and **Spring Boot 3.4.5**. It decouples HTTP ingestion from ledger mutation using an in-memory background worker while enforcing **idempotency**, **strict sequence-based ordering**, **poison-pill protection**, **automated retries**, and **structured audit reporting**.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Processing & Concurrency Guarantees](#processing--concurrency-guarantees)
3. [Design Trade-Offs & Out-of-Order Strategy](#design-trade-offs--out-of-order-strategy)
4. [Transaction Lifecycle](#transaction-lifecycle)
5. [Sample Input & Actual Output](#sample-input--actual-output)
6. [REST API Reference](#rest-api-reference)
7. [Configuration & Running the Application](#configuration--running-the-application)
8. [Testing](#testing)
9. [Sample `curl` Commands](#sample-curl-commands)
10. [AI-Assisted Development Usage](#ai-assisted-development-usage)
11. [Production Hardening Roadmap](#production-hardening-roadmap)
12. [Project Structure](#project-structure)
13. [Postman Collection](#postman-collection)

---

## Architecture Overview

The service follows a clean layered architecture where thin REST adapters validate and enqueue incoming payloads while a dedicated single-threaded background worker serializes all state transitions, sequence watermark advances, retries, and ledger updates.

```text
                       ┌──────────────────────────────────────┐
   HTTP Requests       │            REST API Layer            │
  ───────────────────► │  TransactionController               │
   202 Accepted /      │  AccountController                   │
   200 OK / 4xx JSON   │  ReportController                    │
  ◄─────────────────── │  GlobalExceptionHandler              │
                       └───────────────┬──────────────────────┘
                                       │ enqueue / query
                                       ▼
                       ┌──────────────────────────────────────┐
                       │     BackgroundTransactionWorker      │
                       │    (Queue + tx-processor-worker)     │
                       └───────────────┬──────────────────────┘
                                       │ serialized execution
                                       ▼
                       ┌──────────────────────────────────────┐
                       │    TransactionProcessingService      │
                       │  • Validation & IdempotencyStore     │
                       │  • SequenceOrderingManager           │
                       │  • RetryExecutor & Cascade Draining  │
                       │  • Structured PII-Masked Logging     │
                       └───────────────┬──────────────────────┘
                                       │ atomic ledger updates
                                       ▼
                       ┌──────────────────────────────────────┐
                       │          AccountLedgerStore          │
                       │  • Current Account Balances          │
                       │  • Immutable LedgerEntry History     │
                       │  • Atomic AccountSnapshot Reads      │
                       └──────────────────────────────────────┘
```

### Core Components

| Layer / Component | Responsibility |
| :--- | :--- |
| **`TransactionController`** | Handles `POST /api/transactions`, `POST /api/transactions/batch`, and `GET /api/transactions/{transactionId}`. Validates single submissions synchronously before returning `400 Bad Request` or `202 Accepted`, routing failure auditing and watermark resolution onto `tx-processor-worker`. |
| **`AccountController`** | Exposes `GET /api/accounts` for all balances and `GET /api/accounts/{accountId}` using an atomic `AccountSnapshot` read (`currentBalance` + `ledgerEntries` under a single lock). |
| **`ReportController`** | Exposes `GET /api/reports/summary` with live processing counts, retry totals, atomic sequence snapshot (`nextExpectedSequence`, `missingSequences`, `pendingBufferedTransactionIds`), failed records, and final balances. |
| **`GlobalExceptionHandler`** | `@RestControllerAdvice` mapping validation errors (`400`), missing resources and Spring Boot 3 `NoResourceFoundException` (including `/favicon.ico`) (`404`), malformed JSON (`400`), and unexpected errors (`500`) to structured `ApiErrorResponse` JSON without leaking stack traces. |
| **`TransactionInputSource`** | Pluggable ingestion abstraction (`ingestion/` package) with `JsonFileTransactionSource` loading configurable batch inputs from `processor.input-file-path`. |
| **`BackgroundTransactionWorker`** | Owns an asynchronous `BlockingQueue` drained by the dedicated `tx-processor-worker` thread for both valid transactions and single-request validation-failure resolutions. Supports graceful shutdown via `@PreDestroy` (`event=WORKER_STOPPED`) and deterministic synchronization (`awaitIdle`). |
| **`TransactionProcessingService`** | Orchestrates validation, atomic idempotency claims, sequence buffering and conflict detection, cascade draining, retry execution, non-retryable failure isolation, audit recording, and summary generation. |
| **`RetryExecutor`** | Retries `TransientProcessingException` up to `processor.max-retries` with linear backoff (`processor.retry-delay-ms * attempt`), transitioning through `RETRY_PENDING` -> `PROCESSED` or `FAILED` (`RetryExhaustedException`). |
| **`AccountLedgerStore` & `IdempotencyStore`** | Thread-safe in-memory stores maintaining `BigDecimal` balances with per-account `ReentrantLock` synchronization, atomic `AccountSnapshot` reads, append-only `LedgerEntry` records (`CREDIT`, `DEBIT`, `REVERSAL`), and business-key idempotency state. |
| **`BackgroundBatchRunner`** | Optional startup runner (controlled by `app.demo.run-on-startup`) in `service/` that loads `sample-transactions.json` into the background worker and prints a formatted startup summary table. |

---

## Processing & Concurrency Guarantees

### 1. Asynchronous Decoupling & Thread Safety
- Ingestion endpoints return **`202 Accepted`** immediately after enqueuing valid transactions, decoupling HTTP client latency from downstream processing and retry backoff.
- All state transitions, sequence watermark advances, cascade drains, and ledger mutations are serialized strictly on **`tx-processor-worker`**—including validation-failure audit/unblocking triggered by rejected `POST /api/transactions` requests—preventing HTTP threads from racing with the background worker.
- Per-account reads (`getLedgerEntries` and `getAccountSnapshot`) acquire the same per-account `ReentrantLock` used by `applyTransaction`, guaranteeing readers never observe torn balances or partially mutated `ArrayList` ledgers.

### 2. Idempotency & Duplicate Detection
- Every business transaction is keyed by **`transactionId`** in `IdempotencyStore`, which exposes atomic `recordReceivedIfAbsent`, `tryClaimForProcessing`, and `recordValidationFailure` operations backed by `ConcurrentHashMap`.
- Replaying a previously seen `transactionId`—even with a brand-new `requestId`, later in the same batch, or while the original transaction is still buffered as **`PENDING`**—marks the replay as **`DUPLICATE`**, increments duplicate metrics, and guarantees **zero duplicate ledger mutations**.
- A malformed request sharing a `transactionId` with an already queued (`RECEIVED`), buffered (`PENDING`), in-flight, or `PROCESSED` transaction cannot overwrite that valid record to `FAILED`.

### 3. Strict Sequence Ordering, Conflict Protection & Cascade Draining
- `SequenceOrderingManager` tracks a monotonic **`nextExpectedSequence`** watermark starting at `1` under a `ReentrantLock`, exposing atomic `SequenceSnapshot` reads for reporting.
- **In-order arrival (`sequenceNumber <= nextExpectedSequence`):** Processed immediately (`OrderingDecision.PROCESS_NOW`); watermark advances when resolved.
- **Out-of-order arrival (`sequenceNumber > nextExpectedSequence`):** Buffered via `putIfAbsent` with status **`PENDING`** (`OrderingDecision.BUFFERED`), and gaps are surfaced in `missingSequences`.
- **Sequence collision protection:** If a second distinct valid `transactionId` arrives targeting an already-buffered future sequence number, `OrderingDecision.SEQUENCE_CONFLICT` marks the conflicting transaction **`FAILED`** instead of silently overwriting the original buffered item.
- **Cascade drain:** Once the missing sequence resolves, all contiguous buffered transactions (`nextExpectedSequence`, `nextExpectedSequence + 1`, ...) drain automatically in strict sequence order.

### 4. Poison-Pill Protection & Batch Isolation
- Invalid payloads (for example, a negative `amount`) fail validation immediately with **`attemptCount: 0`** (avoiding wasted retries) and are recorded as **`FAILED`**.
- For single-transaction submissions (`POST /api/transactions`), the API returns **`400 Bad Request`** with structured `fieldErrors` immediately and enqueues validation-failure auditing and safe watermark resolution onto `tx-processor-worker`.
- For batch submissions (`POST /api/transactions/batch`), invalid items are isolated as **`FAILED`** without rejecting valid items in the same batch.
- **Stranded-buffer guard:** Validation failures resolve their sequence via `markValidationFailureResolvedAndPopNextReady`, which refuses to mark a sequence resolved if a valid transaction is already buffered at that same sequence number—preventing premature watermark jumps.

### 5. Automated Transient Retries & Non-Retryable Failure Safety
- Valid transactions encountering `TransientProcessingException` transition through **`RETRY_PENDING`** and retry up to `processor.max-retries`.
- If a retry succeeds, the ledger mutation executes **exactly once** and the record finishes as **`PROCESSED`**.
- If retries are exhausted (`RetryExhaustedException`), or if a downstream component throws an unexpected non-retryable `RuntimeException`, the transaction is transitioned to **`FAILED`**, the account ledger remains untouched, and the sequence watermark still advances so buffered downstream transactions never deadlock.

### 6. Observability & PII Protection
- All lifecycle transitions emit structured key-value log events (`event=TXN_STATE_CHANGE`, `event=WORKER_STARTED`, `event=WORKER_STOPPED`, `event=API_PAYLOAD_ERROR`).
- Account identifiers are masked in application logs via `LogMaskingUtil` (e.g., `accountId=ACC-***1`) to avoid exposing sensitive customer references in log aggregators.
- Live operational visibility is available via `GET /api/reports/summary` (`countsByStatus`, `totalRetriesPerformed`, `nextExpectedSequence`, `missingSequences`, `pendingBufferedTransactionIds`, `failedRecords`, and `finalAccountBalances`) and the startup summary table.

---

## Design Trade-Offs & Out-of-Order Strategy

### Why Option A (Global Sequence-Based Processing) Was Chosen
The FDE L2 specification offers three out-of-order strategies:
- **Option A — Sequence-Based Processing (Chosen):** Buffer future sequences as `PENDING`, drain contiguously when predecessors resolve, and report `missingSequences`.
- **Option B — State-Based Processing:** Enforce valid per-transaction state transitions (e.g., `AUTHORIZED` -> `SETTLED`), suited to multi-step lifecycle workflows rather than independent financial postings.
- **Option C — Deterministic Latest-State Processing:** Use `eventTime` or version numbers to keep only the latest snapshot and discard older events, suited to mutable profile/balance snapshots rather than additive append-only ledger entries where every `CREDIT`/`DEBIT` must be applied.

**Option A** aligns directly with the Section 9.8 test dataset (`sequence` values `1..5` across `ACC-201`, `ACC-202`, and `ACC-203` arriving as `[2, 1, 2-dup, 3, 4-bad, 5]`) and ensures additive ledger postings apply in deterministic order without losing intermediate transactions. Advancing the watermark on **terminal states (`PROCESSED` or `FAILED`)** guarantees that invalid records like `TXN-2004` (sequence `4`) or retry-exhausted records do not permanently deadlock sequence `5` (`TXN-2005`).

### Explicit Trade-Off: Global Watermark vs. Per-Account Partitioning
- **Trade-off in this assessment build:** A single global `nextExpectedSequence` watermark is simple, auditable, and matches a globally sequenced batch feed, but introduces **head-of-line blocking**—a missing or slow sequence for `ACC-202` delays subsequent higher sequences belonging to unrelated accounts such as `ACC-203`.
- **Production evolution:** Partition ordering and sequence watermarks **per `accountId`** (matching Kafka/SQS partition keys) so accounts process concurrently without cross-account blocking.

### Domain Semantics (`REVERSAL` and `eventTime`)
- **`REVERSAL` semantics:** Modeled as a compensating credit (`currentBalance.add(amount)`), refunding a previously debited positive `amount` back to the account while preserving a strictly positive `amount > 0` validation invariant and an immutable `REVERSAL` ledger entry.
- **`eventTime` semantics:** Accepted as an optional ISO-8601 UTC timestamp (`Instant`) for upstream traceability and audit context; execution ordering is driven deterministically by `sequenceNumber` so clock skew between upstream producers cannot corrupt sequence order.

---

## Transaction Lifecycle

| Status | Description |
| :--- | :--- |
| **`RECEIVED`** | Accepted by the API and enqueued for asynchronous background processing. |
| **`PENDING`** | Valid transaction arrived ahead of `nextExpectedSequence` and is buffered waiting for earlier sequence numbers. |
| **`PROCESSING`** | Currently executing downstream gateway and ledger mutation logic on `tx-processor-worker`. |
| **`RETRY_PENDING`** | Encountered a transient error and is queued for an automated retry attempt. |
| **`PROCESSED`** | Successfully applied to `AccountLedgerStore` with a recorded `LedgerEntry`. |
| **`DUPLICATE`** | Replayed `transactionId` detected; ignored without mutating balances. |
| **`FAILED`** | Permanently failed validation (`attemptCount: 0`), sequence conflict, retry exhaustion, or non-retryable runtime error; audited with `statusReason`. |

---

## Sample Input & Actual Output

### Sample Input (FDE L2 Section 9.8 Dataset — `src/main/resources/sample-transactions.json`)

| Arrival Order | `transactionId` | `requestId` | `sequenceNumber` | `accountId` | `transactionType` | `amount` | Expected Outcome |
| :---: | :--- | :--- | :---: | :--- | :--- | :---: | :--- |
| 1 | `TXN-2002` | `REQ-2` | 2 | `ACC-201` | `DEBIT` | `40.00` | Buffered `PENDING` (waiting for seq 1), then `PROCESSED` on cascade drain |
| 2 | `TXN-2001` | `REQ-1` | 1 | `ACC-201` | `CREDIT` | `100.00` | `PROCESSED` immediately; triggers cascade drain of `TXN-2002` |
| 3 | `TXN-2002` | `REQ-2-DUP` | 2 | `ACC-201` | `DEBIT` | `40.00` | `DUPLICATE` (ignored; no second debit) |
| 4 | `TXN-2003` | `REQ-3` | 3 | `ACC-201` | `CREDIT` | `25.00` | `PROCESSED` (`ACC-201` balance = `85.00`) |
| 5 | `TXN-2004` | `REQ-4` | 4 | `ACC-202` | `DEBIT` | `-10.00` | `FAILED` validation (`attemptCount: 0`); watermark advances to 5 |
| 6 | `TXN-2005` | `REQ-5` | 5 | `ACC-203` | `CREDIT` | `500.00` | Transient failure on attempt 1 -> `RETRY_PENDING` -> `PROCESSED` on attempt 2 (`ACC-203` balance = `500.00`) |

### Actual Startup Console Summary (`BackgroundBatchRunner`)

```text
+---------------------------+------------------------------------------+
| IDEMPOTENT TRANSACTION PROCESSOR - STARTUP SUMMARY                   |
+---------------------------+------------------------------------------+
| Total Received            | 6                                        |
| Retries Performed         | 1                                        |
| Next Expected Sequence    | 6                                        |
| Missing Sequences         | []                                       |
| Pending Buffered Txns     | []                                       |
+---------------------------+------------------------------------------+
| STATUS COUNTS             | COUNT                                    |
+---------------------------+------------------------------------------+
| PROCESSED                 | 4                                        |
| PENDING                   | 0                                        |
| DUPLICATE                 | 1                                        |
| RETRY_PENDING             | 0                                        |
| FAILED                    | 1                                        |
+---------------------------+------------------------------------------+
| ACCOUNT BALANCES          | BALANCE                                  |
+---------------------------+------------------------------------------+
| ACC-201                   | 85.00                                    |
| ACC-203                   | 500.00                                   |
+---------------------------+------------------------------------------+
| FAILED RECORDS                                                       |
+---------------------------+------------------------------------------+
| TXN-2004 (seq 4)          | amount must be strictly greater than ... |
+---------------------------+------------------------------------------+
```

### Actual `GET /api/reports/summary` JSON Response

```json
{
  "totalReceived": 6,
  "countsByStatus": {
    "PROCESSED": 4,
    "PENDING": 0,
    "DUPLICATE": 1,
    "RETRY_PENDING": 0,
    "FAILED": 1
  },
  "totalRetriesPerformed": 1,
  "nextExpectedSequence": 6,
  "missingSequences": [],
  "pendingBufferedTransactionIds": [],
  "failedRecords": [
    {
      "transactionId": "TXN-2004",
      "requestId": "REQ-4",
      "sequenceNumber": 4,
      "reason": "amount must be strictly greater than 0 (received: -10.00)"
    }
  ],
  "finalAccountBalances": {
    "ACC-201": 85.00,
    "ACC-203": 500.00
  }
}
```

---

## REST API Reference

### Request Payload Schema (`TransactionRequest`)

```json
{
  "transactionId": "TXN-2006",
  "requestId": "REQ-6",
  "accountId": "ACC-201",
  "transactionType": "CREDIT",
  "amount": 15.00,
  "currency": "USD",
  "sequenceNumber": 6,
  "eventTime": "2026-01-15T10:05:00Z"
}
```

- **`transactionType`**: `CREDIT`, `DEBIT`, or `REVERSAL`
- **`amount`**: Strictly positive decimal (`> 0`)
- **`currency`**: 3-letter uppercase ISO currency code (e.g., `USD`)
- **`sequenceNumber`**: Positive integer (`>= 1`)
- **`eventTime`**: Optional ISO-8601 UTC timestamp

### Endpoints

| Method | Endpoint | Success Status | Description |
| :--- | :--- | :---: | :--- |
| `POST` | `/api/transactions` | `202 Accepted` | Synchronously validates and enqueues a single transaction. Returns `400 Bad Request` with `fieldErrors` if invalid while asynchronously auditing and unblocking the sequence on `tx-processor-worker`. |
| `POST` | `/api/transactions/batch` | `202 Accepted` | Enqueues a non-empty JSON array of transactions for asynchronous processing. Returns `400 Bad Request` if empty. |
| `GET` | `/api/transactions/{transactionId}` | `200 OK` | Returns the `TransactionAuditRecord` for a transaction, or `404 Not Found`. |
| `GET` | `/api/accounts` | `200 OK` | Returns a JSON map of all known `accountId` keys to their current `BigDecimal` balances. |
| `GET` | `/api/accounts/{accountId}` | `200 OK` | Returns an atomic `AccountDetailsResponse` (`accountId`, `currentBalance`, `transactionCount`, and ordered `transactions` ledger entries), or `404 Not Found`. |
| `GET` | `/api/reports/summary` | `200 OK` | Returns `ProcessingSummary` containing status totals, retries, sequence watermark, missing gaps, pending buffer IDs, failed records, and final balances. |

### Error Response Format (`ApiErrorResponse`)

```json
{
  "timestamp": "2026-11-26T20:49:19.206Z",
  "status": 400,
  "error": "Bad Request",
  "message": "Transaction validation failed",
  "fieldErrors": [
    "amount must be strictly greater than 0 (received: -25.00)"
  ]
}
```

---

## Configuration & Running the Application

### Prerequisites
- **Java 17** or newer
- **Maven 3.8+**

### Key Properties (`src/main/resources/application.yml`)

```yaml
server:
  port: ${SERVER_PORT:8080}

app:
  demo:
    run-on-startup: true

processor:
  input-file-path: classpath:sample-transactions.json
  max-retries: 3
  retry-delay-ms: 100
  simulated-transient-failures:
    TXN-2005: 1
```

### Start on Default Port (`8080`)

```bash
mvn spring-boot:run
```

### Start on a Custom Port (e.g., `8081` if `8080` is occupied)

```bash
# macOS / Linux / Git Bash
mvn spring-boot:run -Dspring-boot.run.arguments="--server.port=8081"
```

```cmd
:: Windows Command Prompt
mvn spring-boot:run -Dspring-boot.run.arguments="--server.port=8081"
```

Or configure via environment variable using `server.port: ${SERVER_PORT:8080}` in `application.yml`:

```bash
SERVER_PORT=8081 mvn spring-boot:run
```

### Run the Packaged Executable JAR

```bash
mvn clean verify
java -jar target/idempotent-transaction-processor-1.0.0.jar
```

### Disable Startup Demo Data

By default, the startup demo loads `sample-transactions.json` (sequences `1` through `5`, leaving `nextExpectedSequence` at `6`). To start with an empty ledger:

```bash
mvn spring-boot:run -Dspring-boot.run.arguments="--app.demo.run-on-startup=false"
```

---

## Testing

Run the full Maven clean build, unit tests, integration tests, and fat JAR packaging:

```bash
mvn clean verify
```

### Automated Test Coverage (18 Tests — Zero `Thread.sleep()`)

All tests run deterministically using `BackgroundTransactionWorker.awaitIdle(...)`, `processor.retry-delay-ms=0`, and full state/gateway resets in `@BeforeEach`.

| Test Suite | Tests | Verified Scenarios |
| :--- | :---: | :--- |
| **`RetryExecutorTest`** (Unit) | 6 | Transient failure recovery (`RETRY_PENDING` -> `PROCESSED`) with single ledger mutation; retry exhaustion at `max-retries` leaving ledger untouched; direct `RetryExhaustedException` attempt count; zero-attempt permanent validation failure; non-retryable exception bypass in `RetryExecutor`; non-retryable `RuntimeException` in `TransactionProcessingService` marking `FAILED` and unblocking the next buffered sequence. |
| **`TransactionProcessorIntegrationTest`** (Integration) | 7 | In-order `CREDIT`/`DEBIT`/`REVERSAL` ledger updates; idempotent replay rejection; out-of-order batch buffering & cascade drain; synchronous `400` validation failure asynchronously unblocking buffered sequences on the worker; invalid payload sharing a sequence with an already-buffered valid transaction without stranding the buffered transaction; `400` on empty batch / malformed JSON; `404` on unknown IDs. |
| **`TransactionRetryAndBatchIntegrationTest`** (Integration) | 5 | End-to-end retry recovery (`TXN-RETRY-RECOVER`); retry exhaustion + buffered sequence unblocking (`TXN-RETRY-EXHAUST`); batch invalid-record isolation (`202 Accepted` with invalid item isolated as `FAILED`); duplicate submitted while `PENDING`; full Section 9.8 6-record dataset (`ACC-201: 85.00`, `ACC-203: 500.00`, `PROCESSED: 4`, `DUPLICATE: 1`, `FAILED: 1`, `nextExpectedSequence: 6`). |

---

## Sample `curl` Commands

> **Note:** The commands below target the default port `8080` (replace with `8081` if started with `--server.port=8081` or `SERVER_PORT=8081`) and assume the startup demo has already processed sequences `1`–`5` (`nextExpectedSequence = 6`, `ACC-201 = 85.00`, `ACC-203 = 500.00`).

### macOS / Linux / Git Bash (`curl`)

#### 1. Inspect Summary Report & Accounts
```bash
curl -s http://localhost:8080/api/reports/summary | jq
curl -s http://localhost:8080/api/accounts | jq
curl -s http://localhost:8080/api/accounts/ACC-201 | jq
```

#### 2. Inspect a Failed Transaction Audit Record
```bash
curl -s http://localhost:8080/api/transactions/TXN-2004 | jq
```

#### 3. Submit an In-Order Single Transaction (Sequence `6`)
```bash
curl -s -X POST http://localhost:8080/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "transactionId": "TXN-2006",
    "requestId": "REQ-6",
    "accountId": "ACC-201",
    "transactionType": "CREDIT",
    "amount": 15.00,
    "currency": "USD",
    "sequenceNumber": 6,
    "eventTime": "2026-01-15T10:05:00Z"
  }' | jq
```

#### 4. Submit a Batch with an Out-of-Order Item (Sequence `8`) and a Duplicate Replay (`TXN-2006`)
```bash
curl -s -X POST http://localhost:8080/api/transactions/batch \
  -H "Content-Type: application/json" \
  -d '[
    {
      "transactionId": "TXN-2008",
      "requestId": "REQ-8",
      "accountId": "ACC-201",
      "transactionType": "DEBIT",
      "amount": 20.00,
      "currency": "USD",
      "sequenceNumber": 8,
      "eventTime": "2026-01-15T10:07:00Z"
    },
    {
      "transactionId": "TXN-2006",
      "requestId": "REQ-6-DUP",
      "accountId": "ACC-201",
      "transactionType": "CREDIT",
      "amount": 15.00,
      "currency": "USD",
      "sequenceNumber": 6,
      "eventTime": "2026-01-15T10:05:00Z"
    }
  ]' | jq
```

#### 5. Send Missing Sequence `7` to Trigger Cascade Drain of Sequence `8`
```bash
curl -s -X POST http://localhost:8080/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "transactionId": "TXN-2007",
    "requestId": "REQ-7",
    "accountId": "ACC-201",
    "transactionType": "CREDIT",
    "amount": 50.00,
    "currency": "USD",
    "sequenceNumber": 7,
    "eventTime": "2026-01-15T10:06:00Z"
  }' | jq

# Confirm ACC-201 balance settles at 130.00, PENDING = 0, nextExpectedSequence = 9
curl -s http://localhost:8080/api/reports/summary | jq
```

---

### Windows Command Prompt (`curl.exe`)

```cmd
:: 1. Inspect summary, all accounts, and ACC-201 ledger history
curl.exe http://localhost:8080/api/reports/summary
curl.exe http://localhost:8080/api/accounts
curl.exe http://localhost:8080/api/accounts/ACC-201

:: 2. Inspect failed startup transaction TXN-2004
curl.exe http://localhost:8080/api/transactions/TXN-2004

:: 3. Post sequence 6 (+15.00 CREDIT to ACC-201 -> balance 100.00)
curl.exe -X POST http://localhost:8080/api/transactions -H "Content-Type: application/json" -d "{\"transactionId\":\"TXN-2006\",\"requestId\":\"REQ-6\",\"accountId\":\"ACC-201\",\"transactionType\":\"CREDIT\",\"amount\":15.00,\"currency\":\"USD\",\"sequenceNumber\":6,\"eventTime\":\"2026-01-15T10:05:00Z\"}"

:: 4. Post batch: out-of-order sequence 8 (buffered as PENDING) + duplicate TXN-2006 (DUPLICATE)
curl.exe -X POST http://localhost:8080/api/transactions/batch -H "Content-Type: application/json" -d "[{\"transactionId\":\"TXN-2008\",\"requestId\":\"REQ-8\",\"accountId\":\"ACC-201\",\"transactionType\":\"DEBIT\",\"amount\":20.00,\"currency\":\"USD\",\"sequenceNumber\":8,\"eventTime\":\"2026-01-15T10:07:00Z\"},{\"transactionId\":\"TXN-2006\",\"requestId\":\"REQ-6-DUP\",\"accountId\":\"ACC-201\",\"transactionType\":\"CREDIT\",\"amount\":15.00,\"currency\":\"USD\",\"sequenceNumber\":6,\"eventTime\":\"2026-01-15T10:05:00Z\"}]"

:: 5. Verify missingSequences: [7] and pendingBufferedTransactionIds: ["TXN-2008"]
curl.exe http://localhost:8080/api/reports/summary

:: 6. Post missing sequence 7 (+50.00 CREDIT) to drain TXN-2008 (-20.00 DEBIT) -> balance 130.00
curl.exe -X POST http://localhost:8080/api/transactions -H "Content-Type: application/json" -d "{\"transactionId\":\"TXN-2007\",\"requestId\":\"REQ-7\",\"accountId\":\"ACC-201\",\"transactionType\":\"CREDIT\",\"amount\":50.00,\"currency\":\"USD\",\"sequenceNumber\":7,\"eventTime\":\"2026-01-15T10:06:00Z\"}"

:: 7. Confirm final summary (nextExpectedSequence: 9, PENDING: 0, ACC-201: 130.00)
curl.exe http://localhost:8080/api/reports/summary
```

---

## AI-Assisted Development Usage

AI coding assistants were used intentionally to accelerate delivery without relinquishing engineering ownership:
- **Accelerated areas:** Initial Spring Boot project scaffolding, Java `record` DTOs, `GlobalExceptionHandler` mappings, repetitive MockMvc assertions, and JUnit 5 test templates.
- **Engineer review, verification & critical corrections:**
  - **Poison-pill sequence deadlock (`TXN-2004`) & buffer stranding:** Caught and resolved the deadlock where an invalid sequence (`TXN-2004`, seq 4) would stall `TXN-2005` (seq 5), then hardened `SequenceOrderingManager` so an invalid payload colliding with an already-buffered valid sequence cannot advance the watermark past and strand the buffered item.
  - **Concurrency & HTTP-thread isolation:** Refactored single-request validation-failure resolution off HTTP threads onto `tx-processor-worker`, added per-account locked `AccountSnapshot` reads to eliminate unlocked `ArrayList` reads, and added non-retryable `RuntimeException` handling so downstream bugs cannot freeze the sequence watermark.
  - **Deterministic testing:** Replaced flaky `Thread.sleep()` waits with a synchronization barrier (`BackgroundTransactionWorker.awaitIdle(...)`) and zero-delay retry properties so all 18 tests run fast and deterministically.
  - **Intentional scope control:** Kept full user authentication/RBAC, distributed transactions, and external infrastructure out of scope per FDE L2 Section 9.3, focusing effort on core idempotency, ordering, resilience, and observability guarantees.

---

## Production Hardening Roadmap

To promote this service from an in-memory reference implementation to a multi-instance production workload:

1. **Durable Relational Persistence & Atomic Locking:** Replace `InMemoryIdempotencyStore` and `InMemoryAccountLedgerStore` with PostgreSQL (or equivalent RDBMS), enforcing a database `UNIQUE` constraint on `transaction_id`, storing `account_balance` updates with optimistic locking (`@Version`) or `SELECT ... FOR UPDATE`, and committing the idempotency record + ledger entry + balance update inside a single `@Transactional` boundary.
2. **Partitioned Distributed Messaging:** Replace the in-memory `LinkedBlockingQueue` with Apache Kafka or Amazon SQS FIFO **partitioned by `accountId`**. This enables horizontal scaling across worker pods while preserving strict per-account ordering and eliminating cross-account head-of-line blocking.
3. **Dead Letter Queue (DLQ) & Replay Tooling:** Route retry-exhausted transactions, non-retryable runtime errors, and sequence conflicts to a dedicated DLQ with error classification metadata, alerting, and an idempotent operator replay endpoint/job.
4. **Production Observability:** Export Micrometer/Prometheus counters and histograms (`tx_processed_total`, `tx_duplicates_total`, `tx_retries_total`, `tx_dlq_total`, queue depth, buffer age), propagate W3C `traceId` / `correlationId` via OpenTelemetry and SLF4J MDC, and emit structured JSON logs (Logstash/ECS encoder).
5. **Security & Operational Governance:** Place endpoints behind an API Gateway enforcing **mTLS** or **OAuth2 client credentials** (service-to-service scopes for ingestion vs. reporting), externalize secrets via AWS Secrets Manager / Vault, enforce request size limits and rate limiting, and wire Spring Boot Actuator `/actuator/health/readiness` and `/liveness` probes for Kubernetes deployments.

---

## Project Structure

```text
idempotent-transaction-processor/
├── pom.xml
├── README.md
└── src/
    ├── main/
    │   ├── java/com/mphasis/fde/txprocessor/
    │   │   ├── TxProcessorApplication.java
    │   │   ├── api/
    │   │   │   ├── AccountController.java
    │   │   │   ├── GlobalExceptionHandler.java
    │   │   │   ├── ReportController.java
    │   │   │   ├── TransactionController.java
    │   │   │   ├── dto/            # AccountDetailsResponse, ApiErrorResponse, EnqueueResponse
    │   │   │   └── exception/      # ResourceNotFoundException, TransactionValidationException
    │   │   ├── config/             # ProcessorProperties
    │   │   ├── domain/             # AccountSnapshot, FailedTransactionDetail, LedgerEntry, ProcessingSummary, TransactionAuditRecord, TransactionRequest, TransactionStatus, TransactionType
    │   │   ├── ingestion/          # TransactionInputSource, JsonFileTransactionSource
    │   │   ├── observability/      # LogMaskingUtil, ProcessingMetricsCollector
    │   │   ├── ordering/           # SequenceOrderingManager
    │   │   ├── resilience/         # RetryExecutor, DownstreamProcessingGateway, SimulatedResilientGateway, TransientProcessingException, RetryExhaustedException
    │   │   ├── service/            # TransactionProcessingService, BackgroundBatchRunner
    │   │   ├── store/              # AccountLedgerStore, InMemoryAccountLedgerStore, IdempotencyStore, InMemoryIdempotencyStore
    │   │   ├── validation/         # TransactionValidator, ValidationResult
    │   │   └── worker/             # BackgroundTransactionWorker
    │   └── resources/
    │       ├── application.yml
    │       └── sample-transactions.json
    └── test/
        └── java/com/mphasis/fde/txprocessor/
            ├── TransactionProcessorIntegrationTest.java
            ├── TransactionRetryAndBatchIntegrationTest.java
            └── resilience/
                └── RetryExecutorTest.java
```

## Postman Collection 

Import `postman_collection.json` from the repository root to run the 11-step sequential API walkthrough against `http://localhost:8080` after startup.
If running on a custom port (e.g., `8081`), find and replace `8080` with your port in `postman_collection.json` before importing.