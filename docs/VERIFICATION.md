# 2026-12-01 发布角色隔离与预约过载保护

分别运行 HTTP 受理、Outbox 发布和 RocketMQ 消费。对发布器、消费者和 Broker 分别注入故障，单组提交 84 个预约，252 个已受理的请求均按 ID 与数据库终态和消费回执对账。三组恢复至排空分别为 6.38、6.64 和 26.55 秒。每组都保有按序 4 个占位和 80 个候补，期间已有订单查询、付款、重复付款及取消均成功。

混合 166 个热点与普通场次的预约，核对容量、终态、取消后递补及到期重复支付。超时订单无票，支付和退款事件各记一次。真实 MySQL 的截止竞态与租约测试共 16 项通过。默认 Maven 验证 43 项通过、67 项依赖用例按条件单独运行。

预约提交可用 APP_BOOKING_MAX_IN_FLIGHT 限制单实例在途量，默认 0。达到配置上限时返回 ADMISSION_BUSY 和 Retry-After；原幂等键仍可用于重试。故障前已落库且响应丢失的预约，在 Redis 暂停时两档均可回查。真实暂停 Redis 的 96 请求对照中，12 上限两次把 84 个请求转为明确繁忙，已有订单查单、支付和取消均返回 200。健康窗口的受理量与等待权衡详见工作区压力记录。

RocketMQ 的发布和消费角色分别由 APP_MQ_PUBLISHER_ENABLED 和 APP_MQ_CONSUMER_ENABLED 控制，默认均启用。角色隔离验收时关闭数据库补扫，借此独立观察发布、消费和恢复。

# 2026-11-30 预约响应丢失和消息积压恢复

本机代理实际转发预约并丢弃已提交的 HTTP 受理响应。Redis 暂停时，认证用户用原幂等键仍取得同一个预约 ID。变更场次返回 409，其他账号使用该键仍遇到原准入 503，原场次只写入一条预约。回查只读已绑定的 MySQL 记录，每进程最多四个同时等待。

真实 RocketMQ 代理进程暂停约六秒，暂停末观察到 61 条预约消息待发且无消费回执。恢复后继续接收同一场次的请求，最终 80 次受理、80 条回执，观测排空约 2.5 秒。4 条占座和 76 条候补符合提交顺序。暂停期间既有订单的查询、模拟支付和取消成功，重复模拟支付后仍只签发一张票。

单核 Compose 可通过 `EVENT_HTTP_THREADS` 配置 HTTP 工作线程数，默认 200。同应用包下，48 与 200 线程的八场突发分别受理 1,200/1,200 与 1,194/1,200，响应 P95 约 6.39 秒与 8.30 秒。单场持续两组均受理 3,000，48 线程的受理 P95 约 2.58 秒，200 线程约 1.28 秒。48 线程也通过响应丢失、Redis 暂停、RocketMQ 积压和业务恢复复验。Maven 默认 42 项通过，另有 14 项真实 MySQL 关单与支付竞态通过。

# 2026-11-30 预约准入超时与过载保护

Redis 预约准入新增按结果计时，区分正常、明确限流、命令超时、连接失败与在途保护。真实八场次每秒合计 100 请求持续 12 秒的对照中，未设保护的一组 1,061 个 `ADMISSION_UNAVAILABLE` 均记录为 Redis 客户端命令超时。候选最多保留 24 个预约 Redis 检查在途，本地保护返回独立的 `ADMISSION_BUSY` 和 `Retry-After`。

隔离 Redis 暂停 3.5 秒的单次配对中，3 项已经持有订单的查询、模拟支付、取消均成功。候选观察到 3 项耗时下降，但预约受理 78/500→49/500。两边正常低流量均受理 96/96。当前 `APP_BOOKING_REDIS_MAX_IN_FLIGHT` 默认 0，24 可按场景试验。同一幂等键重新提交仍得到原预约。库存、候补入列顺序及占座唯一经过实际数据库核对。证据见工作区第七轮稳定性报告。

# 2026-11-30 Outbox database wait and lease expiry

Real MySQL, Redis and RocketMQ tests paired the unchanged ownership read with a shortcut that skipped it when the guarded update claimed the entire batch. The single-session 50 arrivals/s baseline recorded 13.816 seconds of application-side ownership read time and 0.161 seconds of MySQL statement time over 257 calls. The live InnoDB wait samples were on the session table. The shortcut removed the ownership reads but allocation P95 was higher in both the hotspot and eight-session burst. The retained publisher keeps the ownership read and records separate update and read durations. An already expired batch is left for normal lease recovery before any send is started.

The test windows admitted 360 requests at 12/s for 30 seconds, 1,200 over eight sessions at 100/s for 12 seconds, and 3,000 on one session at 50/s for 60 seconds in each arm, without 503 or client timeouts. The lower-rate and eight-session windows cleared booking receipts. The sustained hotspot still had receipt backlog at the cutoff. Capacity, exclusive holds and FIFO were checked. See the workspace paired report for time samples and crash-recovery evidence.

A real isolated MySQL trigger delayed the Outbox confirmation after RocketMQ delivery. The retained build was forcibly stopped at `SENDING` with one committed consumer receipt. After restart the same event reached `SENT` on attempt two. The receipt, order, and seat counts each remained one, and repeating the HTTP idempotency key returned the same booking. Maven verify passed 39 tests with 66 conditional skips.

# 2026-11-29 Outbox publisher work and drain experiment

One build added separate timers for the scheduler gap, candidate read, lease acquisition, broker send, and database confirmation. It also counted full, partial and empty reads. Paired runs used real MySQL, Redis and RocketMQ. In the existing 50 arrivals/s, 60-second single-session arm, the lease and confirmation calls took 36.09 s and 40.16 s of cumulative publisher time. The observed scheduler gap took 30.87 s, the candidate reads 1.71 s, and the send calls 3.34 s.

Allowing up to four consecutive full reads reduced observed idle time but left 1,467 of 3,091 booking receipts at the observation deadline versus 1,640 with the existing policy. Both single-session arms settled 24 held and 2,976 waiting. In the eight-session burst, the drain experiment also returned fewer HTTP 202 responses. Both runs retained capacity, unique claims, and FIFO checks. The bounded-drain candidate was discarded and the publisher timing and read counters were retained. The workspace report includes each load window and the raw observations.

The retained build completed Maven verification with 38 passes and 66 conditional skips.

# 2026-11-29 Outbox and RocketMQ stage timing

Micrometer records publish wait, broker acknowledgement, first delivery wait and consumer transaction duration by event lane. Delivery wait for scheduled deadlines and replay attempts is excluded from the immediate-message timer. A paired local experiment used the same JAR to compare the existing selection with reserved publisher slots.

In the 50 arrivals/s, 60-second single-session run, mean booking publish wait measured 60.32 s and 60.49 s. Mean store-to-consumer wait measured 9.80 s and 19.95 s. Allocation P95 was 64.38 s and 67.16 s. The reserved-quota experiment was discarded. Retained metrics and archived experiment evidence are recorded in the workspace report.

The existing selection remains in use. `mvn verify` on the retained build completed with 38 passes and 66 conditional skips. The paired load runs used real MySQL, Redis and RocketMQ. They checked capacity, duplicate holds and waitlist ordering for the tested submissions.

# 2026-11-29 Waitlist batch writes

One session allocation transaction writes the waitlist rows, guarded request state updates and per-request notification outbox rows in three bounded statements. A short write rolls back the transaction. The selected request sequence and capacity checks follow the existing ordering.

In isolated HTTP/MySQL/Redis/RocketMQ runs on a 1 CPU application container, 50 arrivals/s for 60 seconds settled 24 held and 2,976 waiting in both arms. Waitlist INSERT statements fell from 2,976 to 97, request status UPDATE statements from 3,000 to 121. Observed HTTP 202 P95 was 5.41 to 1.56 seconds and allocation P95 46.07 to 37.09 seconds. Both runs still had unconfirmed booking message receipts at the observation deadline. Maven verify completed with 38 passes and 66 conditional skips. Detailed metrics and scope are in the workspace round report.

# 2026-11-29 HTTP arrival-rate and allocation experiment

On a single local application container with one CPU, real MySQL, Redis and RocketMQ, 100 requests/s for 12 seconds produced 1,200 HTTP 202 responses in both the one-session and eight-session runs. Within the arrival window, 795 and 1,189 responses completed respectively. HTTP P95 was 5.25 s and 250 ms. At 200/s on one session the load client reached its connection-pool limit, with 1,908 responses and 492 pool timeouts. These measurements describe the tested local workload and duration.

The 50/s, one-session, 60-second run exposed an allocation trade-off. A session precheck reduced allocation batch queries from 3,031 to 154 but increased allocation P95 from 1.73 s to 15.56 s. Both precheck variants were discarded. The alternate implementation passed a real HTTP check with 16 concurrent submissions for a single applicant and FIFO promotion of the first of two waiting applicants after a cancellation. The full comparison and raw evidence are in the workspace architecture report.

# 2026-11-23 Round16: deadline timing and stepped broker checks

Default37 passed/65 conditional skips. Actual SQL/RocketMQ tests expose expiry lag from waiting in Outbox and then another10-second broker delay. Deadline events now publish promptly with the immutable order delivery timestamp; due retries are immediate. Local timer fallback defers future events and fences active/expired leases. Observed scanner-disabled expiry/promotion lag10.482s→1.003s, final delivery replay0.837s. Per configuration, two60-second1/8-session scenarios each have480 arrivals at4/8/12 per second and finish24 HELD/456 WAITING; no HTTP/production-QPS or general latency-speedup claim. Final publisher/business class and image/package fingerprints match. See CODE_REVIEW_R16 and workspace round16 evidence. Learner mastery unchanged.

# 2026-11-21 Round14: diagnostics isolation and broker/deadline checks

A committed inbox/business transaction remains successful when the follow-up consumer diagnostics write is unavailable. Actual MySQL table-rename faults reproduce old retry-after-commit and verify fixed success ACK; a real business-table failure still rolls back and retries, then commits once after restoration. Diagnostics status reconciliation remains a follow-up. Details: CODE_REVIEW_R14.md and workspace round14 report.

Default34 passed/64 conditional skips; separate real-MySQL14 cases (3 new/11 inherited), real-broker2 fault cases and final real-broker load case with120 arrivals at12/sec for each of1/8 sessions. Both finish24 HELD/96 WAITING with exact capacity. Final poll-observed request-to-state p95 approximately664/762ms; not HTTP capacity, long soak, or measured speedup. Cold and mixed-fixture failures retained. Packaged adapter class and image JAR fingerprints match. VideoAtlas/learner/algorithms unchanged; no paid model calls.

> Current standalone results: [independent verification](INDEPENDENCE_VERIFICATION_2026-11-07.md).

> Current architecture: [independent applications](PROJECT_INDEPENDENCE_2026-11-07.md). Earlier combined-deployment results below are historical, not proof of the new split.

> Current repair validation: [2026-11-07 closeout](FINAL_VERIFICATION_2026-11-07.md). Earlier results below retain their original version/scope.

# Verification scope

Baseline snapshot: 2026-11-06. Local results describe a development environment, not production capacity or learner proficiency. Raw private runtime databases, credentials, traces and machine-specific logs are intentionally excluded from the public repository.

## Default reproducible checks

`./scripts/verify.ps1` explicitly collects only this workspace's projects: Python Ruff, Python tests, Java service Maven verify and Gateway Maven verify. The final local baseline recorded Python: 21 passed / 10 conditional skips; Java: 23 passed / 21 conditional skips; Gateway: 4 passed. Conditional real-dependency skips remain separate. A newly uploaded GitHub workflow has not succeeded until its remote run actually completes.

## Real integration work exercised locally

- MySQL transaction ordering/MVCC regression, capacity invariants, repeated booking and authorization boundaries.
- Redis Lua admission, WatchDog lease renewal, cache behavior and stopped-Redis failure paths.
- RocketMQ duplicate delivery, real dead letters, audited replay, uncertain send acknowledgement and publishing-lease recovery.
- XXL-JOB expiration, retry and recovery after missed scheduling; cross-aggregate error isolation.
- Real model/API agent tasks, follow-ups, reports, Postgres checkpoint restart, approval/rejection/cancel, and bounded Docker execution.
- Real S3 two-part upload/resume of approximately 5.4 MB, SHA verification and cross-owner denial. The application limit is 12 MB; this is not a multi-GB upload claim.
- Elasticsearch and CPU retrieval comparison, incremental content cache reuse and partial-index-write recovery.
- Local observability, two-instance service discovery and an isolated single-node Gateway Kubernetes lab.

## Evaluation limits

The 80-case Click 8.1.8 fixed-commit set is AI-authored and contract/source grounded, with 64 development and 16 development-holdout cases. The holdout has been inspected during development; it is not blind or independent human evaluation. V6 recorded 55/56 automatic checks and 20/24 AI-reviewed cases; the later six-case bad-case run is separate and must not be spliced into a new aggregate result.

On 40 AI-path-labeled retrieval queries, BM25 Recall@5=.775, hybrid=.6375 and rerank=.75. Hybrid did not beat BM25 in this sample. A fixed Click constrained pytest recipe recorded 628 passed / 21 skipped / 1 expected failure; those are upstream tests, not 628 tests authored for this application.

The local booking probe used 100 synthetic users / 200 submissions at 20 VU, resulting in 20 held / 80 waiting and matching allocation/capacity counters. It is not a throughput ceiling, production scale or end-to-end fulfillment latency measurement. No external user data or live payment channel is involved.


Repository split: Java source is in A2rae1/EventFulfill; Python Agent source is in A2rae1/RepoLens. Historical joint verification is retained as historical evidence; new repository CI is verified separately.


## 2026-11-09 optimization round one

Unique idempotency reservation, bounded fresh-transaction deadlock retry, 32-request allocation batches, separate publish/reconciliation schedulers and coalesced/bounded Redis-outage reads are implemented. Default Java checks: 27 passed / 38 conditional skips. Real MySQL regression: 17 passed. The separate real MQ/optimization suite: 12 passed, including controlled probes. Both 100-attempt/12-thread booking distributions accepted all 100, with 20 held/80 waiting. These are local samples, not production capacity. Full details and original failures remain in the workspace optimization report.
## 2026-11-14 分配事务复验

满座分配同一场次的一批请求时，真实MySQL对照中候补队首查询33→0、待分配批次读取2→1、无效扣座1→0。最多处理32条，第33条用于安排下一批。真实MySQL定向20项通过，RocketMQ恢复/负载4项通过，单场次及十场次样本各100/100受理。默认回归29通过、40条件跳过。Java镜像JAR与本机包哈希一致。完整证据见工作区的项目八股/第二轮优化实施与验证_2026-11-14.md。

## 2026-11-14 Outbox和补偿扫描复验

待发布事件直接携带追踪头，真实RocketMQ读回保持一致。V11补偿扫描索引在30,000条请求、74条待处理的本机MySQL样本上经过3次交错测试。真实MySQL业务17项及RocketMQ回归5项通过。参考工作区的项目八股/第三轮优化实施与验证_2026-11-14.md。

## 2026-11-20第四轮批处理与真实验证

默认主模块构建34通过、47条件跳过；单独7项真实RocketMQ和2项真实MySQL批租约检查全部通过。普通消息最多32条一批；数据库批租约后按唯一token确认实际归属，再按ID/token批写发送结果。延迟关单单独发送。并发归属不重叠、过期接管、旧租约不能确认新记录、重投/死信及通知一次生效均验证。

96条通知的交错对照，网络发送96→3–4次；固定MQ批次32，租约/归属读取/确认SQL256→9次，计数含定时发布者与显式探针竞争造成的失败尝试，不含候选查询和消费SQL。没有宣称QPS上限或通用32倍提速。100请求/12线程在1/10场次均全部受理，20 HELD/80 WAITING，并核对库存与业务凭据。

普通消息和数据库批处理均可按配置限定/回退；新镜像JAR SHA256与本机构建一致。原始日志、阶段时间定义和所有剩余项见工作区项目八股/第四轮外部对标与优化_2026-11-19.md。未提交/推送，本人掌握未验收。

## 2026-11-30 同场次预约消息合并

`APP_MQ_CONSUME_BATCH_SIZE` 默认 1。热点压测可设为 16。RocketMQ 交给同一次回调的相邻同场次预约消息共用一次分配事务，每条消息仍有独立消费回执。数据库按已提交的预约序号分配。失败时确认已提交的前缀，剩余消息交给 RocketMQ 重试。

同一 JAR 的本机 MySQL、Redis 和 RocketMQ 对照中，单场次 50 次/秒、持续 60 秒，两组均受理 3,000 次，最终均为 24 个占座、2,976 个候补。场次加锁查询 5,041→3,332（含预约受理），分配 P95 65.428→66.444 秒。观察结束时两组仍有未确认的预约消息。较轻单场次的分配 P95 也上升，八场次突发的候选组出现 37 个 503。保留默认逐条消费。

真实恢复测试在 8 条合并消息提交消费事务后、出箱发送状态写回前强制停止应用并重启。原 8 个事件均补发，最终每个事件只有一条回执，最早预约占座，其余 7 个按序候补。原幂等键重试返回原请求 ID。主模块回归另外覆盖批量回执写入失败时分配回滚，以及批次失败时部分确认。
