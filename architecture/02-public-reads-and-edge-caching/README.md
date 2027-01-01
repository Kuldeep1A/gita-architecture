# Public Reads and Edge Caching

**Scope:** Public, read-only scripture delivery across browser, Cloudflare Worker, Cloud Run (FastAPI), and Account A Firestore without introducing Redis for this workload.

**Lifecycle Stage:** Planned → Built → Verified (unit/policy tests and live header inspection; production traffic telemetry pending).

## 1. Problem & Design Plan

Public scripture passages are read-heavy and rarely change, while AI chat, live voice, and translations carry compute and API quotas. The design separates public reads from stateful workloads so repeat reads terminate at the CDN edge before waking Cloud Run or reading Firestore.

## 2. Request Specification & Execution Path

Canonical trace request:

```
GET /api/v1/scriptures/bhagavadgita/passages/47?chapter=2
Accept: application/x-protobuf
```

_(The reader SPA defaults to `/section?chapter=2` to fetch an entire chapter in one call; `GET /api/v1/scriptures` serves the static 11-scripture catalog with zero Firestore reads.)_

| Step | Component | Verified Responsibility |
| --- | --- | --- |
| 1 | **Client & Browser** | TanStack Query (`staleTime: 5m`, `gcTime: 15m`, `retry: false`) + HTTP cache (`max-age=300`) |
| 2 | **Cloudflare Worker** | Validates `CF-Connecting-IP` (missing/comma → `400`); strips untrusted proxy headers (`Host`, `X-Origin-Verify`, `X-Forwarded-For`, `X-Forwarded-Proto`, `X-Real-IP`, `Forwarded`); injects verified IP and `X-Origin-Verify` |
| 3 | **Edge Cache Lookup** | Checks `CACHE_ENABLED`, public `GET` eligibility, and canonical key (`CACHE_VERSION` + path + sorted query + `fmt`); returns `HIT` directly without contacting origin |
| 4 | **Origin Ingress (`ASGI`)** | Generates `X-Request-ID`; checks `X-Origin-Verify` via `hmac.compare_digest()` (`403`, supports rotation); resolves right-to-left `X-Forwarded-For` (`addresses[-hops]`, `400` on invalid); caps query at `1,024 B` (`414`); enforces in-RAM token bucket (`60/min/peer`, `4,096` slots, `429` + `Retry-After`) |
| 5 | **Validation & Service** | Enforces explicit `application/x-protobuf` (`q > 0`, else `406` in prod); strict Pydantic + domain bounds (`422`/`404`); resolves 5 scripture shapes across 11 texts and loads documents concurrently (`asyncio.gather`) |
| 6 | **Firestore & Codec** | Reads Account A Firestore via keyless ADC (`roles/datastore.viewer`, DB-scoped IAM condition) with `3 s` outer/RPC timeout and `retry=None` (`503`); projects flat/nested fields (`502` on corrupt data) and encodes binary Protobuf (or PBLite + XSSI for catalog) |
| 7 | **Edge Return & Store** | For eligible `200` public responses, clones stream (`response.clone()`), strips `Set-Cookie`, `X-Request-ID`, and CORS, stores in `caches.default` (`s-maxage=86400`) via `ctx.waitUntil()`, and rebuilds allowed CORS + security headers (`HSTS`, `nosniff`, `Referrer-Policy`, `Vary: Origin, Accept`) |

## 3. Failure & HTTP Contract Matrix

All error responses return JSON with `Cache-Control: no-store` and `X-Gita-Cache: BYPASS`.

| Status | Layer               | Trigger Condition                                                                  |
| ------ | ------------------- | ---------------------------------------------------------------------------------- |
| `400`  | Worker / FastAPI    | Missing/comma `CF-Connecting-IP` or malformed trusted forwarding header            |
| `403`  | FastAPI Ingress     | Missing, duplicate, or invalid `X-Origin-Verify` secret                            |
| `404`  | Domain / Service    | Unknown scripture ID, missing chapter document, or missing passage                 |
| `406`  | Content Negotiation | Production content request without explicit `application/x-protobuf` (`q > 0`)     |
| `414`  | ASGI Policy         | Query string exceeds `1,024` bytes                                                 |
| `422`  | Router / Pydantic   | Unknown/duplicate query keys or out-of-range coordinates                           |
| `429`  | ASGI Policy         | Per-peer token bucket depleted or peer table full (`Retry-After` returned)         |
| `502`  | Domain Parser       | Malformed or unexpected field type in stored Firestore document                    |
| `503`  | Firestore Repo      | 3-second timeout, Google API error, or auth error (`retry=None`, secrets redacted) |

## 4. Verification Status & Known Gaps

| Area | Status | Evidence or Open Gap |
| --- | --- | --- |
| Worker sanitization, CORS isolation & cache hits | **Verified (Unit)** | `worker.test.mjs` (8 tests; 3 requests → 1 mocked origin call) |
| Origin denial, rotation, `406`, `429`, `503` redaction | **Verified (Unit/Policy)** | `test_production.py`, `test_ingress.py`, `test_limits.py`, `test_firestore.py` |
| Protobuf & PBLite round-trip + fixture compactness | **Verified (Unit)** | `test_proto_scriptures.py`, `test_catalog_pblite.py` |
| Live `HIT` / `MISS` edge separation | **Observed Live** | Chrome DevTools with browser cache disabled |
| Production Firestore read savings & max concurrency | **Unmeasured** | Requires correlating Cloudflare cache metrics with Account A Firestore reads |
| Direct Firestore bypass surface | **Pending Audit** | Checked-in `firestore.rules` (`match /{document=**}`) must be verified locked in production |

**Related Engineering Docs:** [System Design Guide (Medium)](https://kuldeep1a.medium.com/public-reads-without-redis-designing-an-edge-cached-request-lifecycle-with-cloudflare-workers-e99fc47cefdf), [Edge-Case & Scaling Analysis (Substack)](https://kuldeep1a.substack.com/p/beyond-the-architecture-diagram)

_Documented by Kuldeep Dhangar_ · [LinkedIn](https://www.linkedin.com/in/Kuldeep1A) · [Live Site](https://gita.kuldeep1a.com)
