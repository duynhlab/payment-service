# AGENTS.md

`payment-service` authorises, captures, voids and refunds payments. It is the
only writer of payment state and the double-entry ledger, and owns refunds,
webhook event records, idempotency keys, the provider attempt log and
reconciliation runs. Orders, carts, checkout sessions and token issuance belong
elsewhere. The order saga calls this service over gRPC. This file holds what is
true of this repository; the shared Go rules live in the
[duynhlab plugin](https://github.com/duynhlab/skills) (`go-*` skills).

## Contract

- **Canonical contract:** [`homelab/docs/api/payments.md`](https://github.com/duynhlab/homelab/blob/main/docs/api/payments.md);
  shared rules in [`api.md`](https://github.com/duynhlab/homelab/blob/main/docs/api/api.md).
- This repository implements the contract and does not define it. When the two
  disagree, classify the mismatch with
  [Resolving a mismatch](https://github.com/duynhlab/homelab/blob/main/docs/api/README.md#resolving-a-mismatch)
  before changing either side. An implementation that violates the intended
  contract blocks the release tag; the contract is what other services rely on
  when they move money.
- The contract and this code change together, in one change set or a PR pair;
  designed but undeployed behaviour is marked `Planned` in the contract.
- No route, RPC, payload or error inventory belongs here. Manifests, gateway
  routing, NetworkPolicy and database topology live in
  [homelab](https://github.com/duynhlab/homelab).

## Build, test, lint

CI runs these; a green local run means a green pipeline.

```bash
go build ./...
go vet ./...
go test -race ./...
go test -tags=integration ./internal/core/repository/...   # needs Docker (testcontainers)
golangci-lint run
```

Sonar new-code coverage must be ≥80%. The shared Sonar workflow excludes
`**/cmd/**`, `**/internal/core/database.go`, `**/db/migrations/**` and mocks;
repository code counts through the merged integration coverage, so a new
repository method needs an integration test.

To build against an unreleased `pkg`, add one commented `replace` line per
`pkg` module, as the trailer in `go.mod` shows.

## Architecture

Three layers, dependencies one way: transport (`internal/web/v1/` HTTP with
JWT on the private group and HMAC on the webhook, `internal/grpc/v1/` money
RPCs for the order saga) → logic (`internal/logic/v1/` state machine,
idempotency, reconciliation and outbox relay) → core (`internal/core/` domain,
repositories, provider port and client). The idempotency store is
`github.com/duynhlab/pkg/idempotency`.

Reconciliation, doubt resolution, hold expiry, retention reaping and the outbox
relay run on their own tickers and share the pool with the request path. The
`mockpay` subcommand serves the mock provider.

## Invariants

This service moves money. Each rule below exists because breaking it charges
someone twice, loses a refund, or hides a discrepancy.

- **Money is integer minor units, with one hard cap defined in the logic layer**
  so HTTP and gRPC share a single definition and cannot drift apart. An
  over-limit amount is **rejected, never clamped**.
- **A card number must never be accepted, stored or echoed.** The payment method
  is an opaque token. The validator counts total digits rather than the longest
  run, precisely so a PAN cannot be smuggled through inside a token-shaped
  string.
- **The user id comes from JWT claims, never the body**, and reads are scoped by
  owner in SQL. An unscoped lookup is legitimate **only** on the cluster-only
  internal route; using it anywhere reachable from the edge is an IDOR.
- **The state machine is a whitelist *and* a database compare-and-swap.** The
  whitelist gives the good error message; the CAS gives the guarantee. Keep both
  — a lost CAS is a real concurrent writer, not a validation slip.
- **`processing` is doubt, not a verdict.** It is resolved only by learning what
  the provider actually did, never by guessing, and reaching it must never
  trigger the semantic opposite of the operation in doubt.
- **A parked intent must not re-charge.** The provider key is derived from the
  caller's key, so charging on that path would mint a fresh charge for every
  retry that arrives under a new `Idempotency-Key`.
- **Only a succeeded refund may be sealed under an idempotency key.** The caller
  cannot mint a different key for the same refund, so sealing a failure would
  make the money unsendable.
- **Releasing a key runs detached from the request context.** The canonical
  reason to be there is a provider timeout, so the request context is already
  dead; use a fresh context with its own small budget.
- **The webhook fails closed.** An empty signing secret is rejected outright,
  because HMAC with a zero key is publicly computable and would turn the endpoint
  into accept-anything. Comparison is constant-time and timestamp-bounded, and
  only signature, timestamp or infrastructure failures may answer non-2xx.
- **The attempt log is deliberately not transactional with the state change** —
  failing to record what happened must never block the thing that happened. Its
  open-doubt query is deliberately unwindowed, because doubt about money must not
  age out of view.
- **Double entry is enforced at write time:** at least two legs, debits equal
  credits, every amount positive. The ledger imbalance must always be zero.
- **HTTP and gRPC error mappings must agree.** A past bug had one transport
  answer an opaque 500 where its twin answered a precise status for the same
  condition. An unknown outcome answers **503**, not 500, because the same key is
  safe to retry.
- **Reconciliation is detect-only by default,** and auto-heal never calls the
  provider — it converges through the repository's own idempotent path.
- **Single-replica is a migration constraint, not a design one.** The lease makes
  the reconciler a single writer across processes, but one migration is not
  rolling-safe, and that is what pins the replica count.
- **Pooler-safe database settings live in `pkg/dbx`.** One DSN serves the app and
  migrations so both connect identically.
- **Shutdown order is load-bearing:** stop gRPC, stop the background jobs and wait
  for them, and only then close the pool — a tick landing after the pool closes
  acquires from a closed pool. `run()` owns the defers so the process can exit
  non-zero without skipping cleanup.

## Repository map

- `cmd/main.go` — wiring, subcommand dispatch, background jobs, observability, shutdown
- `config/config.go` — env config, `Validate()`, `BuildDSN()`
- `internal/web/v1/` — HTTP: router, webhook handler, reconciliation handler
- `internal/grpc/v1/` — the `PaymentService` implementation
- `internal/logic/v1/` — service, reconciliation, doubt resolution, healing, outbox relay, webhook, metrics, validation
- `internal/core/domain/` — payment, refund, attempt, outbox, lease, reconciliation, errors
- `internal/core/repository/` — payment, ledger, attempt, outbox, webhook, reconciliation, lease
- `internal/core/provider/` — the provider port, the HTTP client, and an in-memory stub
- `internal/mockpay/` — the mock provider served by the `mockpay` subcommand
- `internal/webhooksig/` — HMAC sign and verify
- `db/migrations/` — versioned golang-migrate SQL, embedded
- `middleware/` — tracing and logging only

## Gotchas

- `mockpay` is the **same image** under a different subcommand, so its tag must
  track this service's.
- There is **no `seed` subcommand** — payment ships no demo data. `db/seed/` and
  `internal/core/cache/` exist as empty directories and are untracked leftovers;
  do not read them as features.

## Contribution workflow

- **Integrate on `dev`.** Branch from `dev`, open the PR into `dev`, and
  squash-merge it once CI is green. `main` only takes release promotions
  ([branching and release](https://github.com/duynhlab/homelab/blob/main/docs/platform/ci-cd/branching-and-release.md)).
  Never push to `dev` or `main` directly.
- **One logical change per PR.** Branch names are `<type>/<short-desc>`
  with a prefix CI accepts: `feat/`, `fix/`, `docs/`, `chore/`, `refactor/`,
  `perf/`, `test/`, `ci/`, `build/`.
- **Commits follow [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/)**
  with the `@commitlint/config-conventional` types: `build`, `chore`, `ci`,
  `docs`, `feat`, `fix`, `perf`, `refactor`, `revert`, `style`, `test`.
  The header is `type(scope): description`: an optional scope, a lower-case
  imperative description, no trailing period, at most 72 characters. Mark a
  breaking change with `!` after the type or scope. The body explains what
  and why, wrapped at 72 characters.
- **Author every commit** as
  `duynhne <108656040+duynhne@users.noreply.github.com>` (pass `--author`;
  agent machines default to the bot) and end the message with exactly one
  trailer, `Co-Authored-By: duynhbot <bot@duynh.me>`. No other attribution
  trailer, issue reference or `@`-mention goes in a commit; put issue links
  in the PR description.
- Agents with the [duynhlab plugin](https://github.com/duynhlab/skills)
  follow its `git-pr` skill and Ship runbook for the rest.
