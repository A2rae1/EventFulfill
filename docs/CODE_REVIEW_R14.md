# Round 14 review

Baseline: `07382a3031a91a288582eb16bd67a9e284241031`, the reviewed import of the existing project. Runtime data, credentials, build outputs and local tools were excluded. No remote push.

The production change is limited to the successful-consumption path. A diagnostic `resolved` write can fail after the transactional handler has already committed its inbox and business state. That failure is now recorded as a deferred-diagnostics counter and a sanitized warning rather than turning a committed operation into `RECONSUME_LATER`. Parsing and real business exceptions retain their existing retry path; failure-observation storage is still best-effort. No business exception is swallowed by the new inner catch.

Real fault tests temporarily rename only named tables in the explicitly checked disposable schema. `finally` restores them. With only diagnostics unavailable, the old code commits one receipt/notification but reports a retry; fixed code commits once and reports success without retry. With both notification and diagnostic tables unavailable, the handler still rolls back, records no receipt and retries; after restoration it commits exactly once.

Success/retry observations use the listener's client counters and return path plus SQL effects, not a packet-level broker-ACK trace. This does not claim immunity to transport failures after a successful handler return.

The deadline suite uses a controlled clock and an isolated MySQL schema: before-deadline payment versus duplicate expiry; at-deadline payment/refund versus expiry/allocation with FIFO waiters; and payment blocked on the session lock while the deadline advances. Fourteen tests pass, including three new cases and eleven inherited transactional cases. No payment provider or real-money flow is involved.

The bounded broker probe schedules120 arrivals at12/sec, polls business state every50ms, and separately waits for booking-wakeup receipts. It does not call allocate or enable reconciliation as a shortcut. Warmup is outside measurement. Hot/spread correctness passes before and after the change; the measurements are service-level observations, not HTTP/QPS or soak-test claims. Earlier cold-start and mixed-fixture failures are retained. The final load fixture uses its own fixed database/topic/group and drains old due work before measuring.

No consumer coalescing was shipped: preserving per-message receipts, poison-message handling and trace causality needs a separate experiment. Outstanding diagnostic records can remain stale after an outage; authoritative inbox-based bounded reconciliation is a follow-up, not implemented here. Deadline-message lag and longer stepped loads also remain open.

Validation: default34 passed/64 conditional skips;14 real-MySQL deadline/inherited cases;2 real-broker fault cases, repeated after tightening the warmup ACK barrier; final isolated120-request hot and120-request spread scenarios pass. Packaged and image JAR/class fingerprints are checked separately. VideoAtlas and algorithm code were unchanged; no paid model calls were made.
