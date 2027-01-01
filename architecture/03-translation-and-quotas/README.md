# Translation and Quotas

**Scope:** On-demand Sanskrit-to-English (`en`) and Sanskrit-to-Hindi (`hi`) passage translation on `POST /api/v1/scriptures/{id}/passages/{number}/translate`, backed by multi-tier caching and transactional Account B Firestore budgets without introducing Redis.

**Context:** Extends [Public Reads and Edge Caching](../02-public-reads-and-edge-caching/README.md) from free, edge-cached `GET` reads to paid, origin-guarded `POST` workloads.

**Lifecycle Stage:** Planned → Built → Source-Verified (backend suite passing; live Account B counter inspection completed; production cache hit rate and billing telemetry pending).

---

## 1. Problem & Design Plan

Unlike public scripture reads, on-demand translation invokes a paid external API (Google Cloud Translation v3). Caching at the CDN edge does not cover authenticated or parameterized `POST` workflows, and unguarded origin calls risk two production failures:

- **API stampedes:** Concurrent requests for the same uncached verse trigger duplicate billable calls.
- **Budget overruns:** Parallel requests can race past daily or monthly character limits if counters are updated after the upstream call.

The design puts four cheap, fail-fast gates in front of Google Cloud Translation v3: free stored fast-exits, a single-flight in-memory LRU cache, a durable SHA-256 hash cache in Account B Firestore, and an atomic pre-flight character reservation with failure refunds.

![Translation and quotas request flow](./assets/translation-and-quotas.png)

---

## 2. Request Specification & Execution Path

Canonical endpoint:

```http
POST /api/v1/scriptures/{id}/passages/{number}/translate
Content-Type: application/json

{"target_language": "hi", "layers": ["Sutra", "Bhashya"]}
```

_(`layers` is strictly validated for Yoga Sutra only; Pydantic rejects unknown keys, duplicate layers, and unsupported languages.)_

| Step | Component | Responsibility |
| :-- | :-- | :-- |
| 1 | **API Orchestration** (`app/api/translation.py`) | Enforces `10/min` limit; resolves canonical passage ref; fetches Sanskrit from Account A. |
| 2 | **Stored Fast-Exit** | Returns existing `valmikiramayana` fields (`provider="stored"`) at `$0` cost; skips caches and quotas. |
| 3 | **Filtering & Disconnect** | Flags `empty` and `>= 1,912` UTF-16 (`too_long`); `422` if none eligible; runs `asyncio.gather` under `until_disconnect()` (`400` on drop). |
| 4 | **Tier 1: RAM Single-Flight** (`app/services/translation.py`) | `1,024`-entry `1 hr` LRU; coalesces misses via `asyncio.shield` and waiter count (max `12` unique pending keys). |
| 5 | **Tier 2: Hash Cache** (`FirestoreTranslationStore`) | Queries Account B `translations` (`3 s`, `retry=None`); reuses only on `source_hash` match; degrades gracefully on I/O errors. |
| 6 | **Budget Reservation** (`app/core/cost_quota.py`) | Per-request `admission_lock` (`charge_peer` once); `@async_transactional` update on `public_cost_counters` (`5 s` timeout). |
| 7 | **Translate & Settle** | Calls Cloud Translation v3 (`5 s`, `retry=None`); `settle(0)` refunds global chars on error/cancel (peer count stays); writes Account B then RAM. |

![Atomic Firestore cost counter transaction](./assets/adjust-cost-counter.png)

---

## 3. Configured Limits & Account B Storage Schema

### Active Guardrails

| Guardrail             | Limit                    | Scope                          |
| :-------------------- | :----------------------- | :----------------------------- |
| Burst rate            | `10 req/min`             | Per peer (RAM)                 |
| Daily IP admissions   | `10 req/day`             | Account B (HMAC IP, UTC)       |
| Global daily budget   | `14,000 chars/day`       | Account B (UTC)                |
| Global monthly budget | `450,000 chars/mo`       | Account B (UTC)                |
| Field length cap      | `< 1,912` UTF-16 units   | Per field (`too_long` if over) |
| RAM LRU cache         | `1,024` entries / `1 hr` | Cloud Run RAM                  |
| Single-flight cap     | `12` unique pending keys | Cloud Run RAM                  |

### Account B Firestore Collections

| Collection | Document ID | Purpose |
| :-- | :-- | :-- |
| `translations` | `sha256(ref\|field\|sa\|lang)` | Durable translations + `source_hash` for automatic edit invalidation. |
| `public_cost_counters` | `{YYYY-MM-DD}_translation`, `{YYYY-MM}_translation`, `{YYYY-MM-DD}_translation_{hmac_ip}` | Atomic counters with 35-day `expires_at` (TTL cleanup; dates checked in backend). |

---

## 4. Failure & HTTP Contract Matrix

| Status | Layer | Trigger | Budget Impact |
| :-- | :-- | :-- | :-- |
| `400` | `until_disconnect()` | Client disconnects mid-request | Continues if waiters exist; refunds if cancelled at `0` |
| `422` | Pydantic / API | Invalid payload/layers or zero eligible fields | None |
| `429` | Limiter / `CostQuota` / Provider | Rate/budget cap hit or upstream `ResourceExhausted` (`Retry-After: 60`) | None on local reject; `settle(0)` refund on upstream `429` |
| `503` | Cache / Quota / Provider | `>= 12` pending, quota tx failure, or `GoogleAPIError` | Fail-closed on quota error; `settle(0)` on upstream `503` |
| `504` | `CloudTranslation` | Cloud Translation v3 exceeds `5 s` | Global chars refunded via `settle(0)`; peer count stays |

---

## 5. Verification Status & Scaling Boundaries

| Area | Status | Notes |
| :-- | :-- | :-- |
| Cache, single-flight, `until_disconnect`, transactions & `settle(0)` | **Source-Verified** | Traced in backend source; test suite passing |
| Account B counters & HMAC IP keys | **Observed Live** | Verified in Firestore console (`count` + 35-day `expires_at`) |
| Single-flight & RAM LRU scaling | **Known Limit** | Process-local at `max-instances=1`; splits across containers at `> 1` (Account B stays shared) |
| Cache hit rate, refunds & billing savings | **Unmeasured** | Pending live production traffic |

---

**Related Engineering Docs:** [System Design Guide (Medium)](https://kuldeep1a.medium.com/guarding-paid-apis-without-redis-single-flight-caching-content-hashes-and-transactional-98fe2dd81a38), [Edge-Case & Concurrency Analysis (Substack)](https://kuldeep1a.substack.com/p/protecting-paid-apis-under-concurrency)

_Documented by Kuldeep Dhangar_ · [LinkedIn](https://www.linkedin.com/in/Kuldeep1A) · [Live Site](https://gita.kuldeep1a.com)
