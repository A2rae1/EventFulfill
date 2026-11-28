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
