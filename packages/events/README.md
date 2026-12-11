# @hh/events

`createEventDecisionService(provider).decide(input)` validates and evaluates a caller-supplied batch, compiles context and constructs `DecidedEventsBatch`. Invalid inputs reject; provider failures or invalid answers return `pending` with the original validated input. Empty batches do not invoke the provider.

`createEventService` persists source events and evaluates each event separately with a fresh host snapshot. Channels own source aggregation; `ingestBatch` atomically publishes several distinct events without combining their Decision calls. Processing is serialized within a tenant/account/Agent scope. Ingestion acknowledges storage without waiting for a model. A new arrival or `evaluate(context, eventId)` can retry pending evaluations; idle ticks do not repeatedly call the model. Explicit retries apply only to that event. Targets absent from the current snapshot remain parked.

`input_too_large` is terminal: the event's evaluation becomes `discarded` and leaves the inbound queue. Later arrivals, explicit retries and restarts do not resubmit it. Full source facts, failed Decision input and captured request remain available for inspection. Processing also retires oversize failures left pending by earlier versions before calling the model. Each later event is judged independently; discarded content is neither accumulated nor split into new judgments. Other provider failures retain the existing pending retry behavior.

Source context belongs to the channel and remains in `Event.context`. Optional `Event.decision_preview` is used only when compiling the Decision request; decided batches retain the full original body/context and omit the preview. Optional `Event.memory_policy: 'skip'` excludes routine state snapshots from memory-worthiness questions and downstream long-term memory extraction while preserving normal target routing. A channel can supply `client.detail.source_conversation_id`; together with the host's `connection_id` and the source app, this identifies a source conversation. Immediately before each Decision call, the service reads that conversation's latest `do` judgment into optional `DecisionInput.last_advancement`. It contains the original body, source identity/time, judgment time and targets, without recursively copying previous context. A `do` judgment means work was scheduled, not completed. Scope isolation is supplied by Storage.

The provider receives trusted RequestContext separately as DecisionInvocation, with the evaluation ID and main-session routing ID (or first target when no main session exists). Credentials are resolved by the provider, never added to model context or persisted Decision input.

New immutable EventBatch evidence includes evaluatedAt for both successful and pending judgments. Older batches remain readable without this optional field; diagnostics uses it to select delayed judgments independently of source-message timestamps.

Runtime also supports routing by the Main Chat harness. In this mode a scheduled consumer claims unexpired rows in the same queue. Every 5, 15, 30 or 60 minutes it starts one isolated session if work is available. The eligibility window is the selected interval plus ten minutes. One claim covers all eligible events available at the tick, including valid backlog. Runtime writes the originals, their event IDs, candidate targets and source progress to a private temporary JSONL file. The isolated session receives the path and routing context; it can read pages or search that file through its bound tool, including from a remote Harness. The execution releases its snapshot when it finishes. The host validates the session’s tool submission against the claimed events and their candidate targets. One transaction stores the batch, creates target inbox entries, updates source progress and acknowledges the queue. Failed or superseded attempts leave the original events available. Each target receives its group summary and the corresponding original events.

## Target inboxes

Each Goal or main-session target has its own persistent inbox. `do` and `wait` enter that inbox; `record` remains in event history. The first `do` anchors a fixed window: normally five seconds, or the host budget's two/ten-minute window. New arrivals do not extend its deadline. Within the window, a batch closes early when its count exceeds 128 or its serialized `delivery.batch` UTF-8 size exceeds 256 KiB; otherwise it closes at the deadline. The threshold-crossing event stays intact, so this is a soft batch boundary rather than a model-context limit. A single oversized event is preserved. Each batch includes the earliest `do`, then the oldest eligible entries, finally sorted by enqueue time/ID; old waits left outside that bounded batch remain durable until another `do`. Events after an expired window's deadline enter a later batch. A wait alone never starts execution and is not re-submitted to Decision. Stale-source filtering applies before Decision, not to already routed inbox work.

The existing Conversation receiver accepts one Turn for the frozen delivery, using its persistent Session and normal serial execution. Direct human messages use the normal conversation path. The event module does not own Goal lifecycle or start an additional scheduler.

`EventDeliveryReceiver.accept` must durably deduplicate `deliveryId` and return a matching receipt. Acknowledgement confirms receipt, not completed execution. Failed handoffs remain frozen and pending without blocking other targets; `deliver(context, eventId)` retries them explicitly, and fresh ingestion provides another retry opportunity. Idle ticks do not retry unknown outcomes. Busy or paused targets return known deferral and stay queued, rather than becoming receipt-unconfirmed. Metadata admission is revalidated against the conversation's current Run before queuing/steering. Already accepted duplicate receipts remain recoverable despite an exhausted budget. Target-specific failures retain the work and do not stop other targets.

## Evidence and recovery

`getRequest(context, eventId, batchId?)` returns `{ body, additionalBodies? }` for the event's latest completed Decision attempt, or `null` when no request was captured. The HTTP transport saves the exact serialized body before sending it; subsequent target groups append their exact request bodies in transmission order. Failures retain the captured bodies and retries create a separate attempt. Storage applies the event's tenant/account/Agent scope. Request headers and credentials are excluded. An explicit batchId reads that immutable attempt only after verifying it contains this event; missing attempts and mismatched event/attempt pairs return null.

`getBatch(context, batchId)` returns an immutable Decision input/result, including failed inputs with `result: null`. `getDelivery(context, deliveryId)` returns the frozen target execution batch and remains readable after acknowledgement, so queued Runtime turns can compile their context later. New deliveries use their own ID as `parentBatchId`; this is distinct from individual Decision evaluation IDs. Event records retain original source facts and per-target judgments. Delivery state accounts for both unflushed inbox entries and unacknowledged handoffs.

`hasRequest(context, requestId)` 按入库幂等键精确查询是否已持久化，不扫描事件列表，也不触发 Decision。Scheduler 只在旧 Goal 计划切换为定向投递时使用它，避免“事件已入库、计划游标未推进”的崩溃窗口造成跨通道重复投递。

Omitting both Decision and its snapshot enables capture-only operation. Events remain queued across restarts until a Decision is configured. Source subscriptions and collection policy remain channel responsibilities.

Call `upgradeEventStorage(storage, context)` before starting ingestion for a scope; Runtime Service does this during assembly. Upgrades are scoped, transactional and repeatable. Original legacy records are archived in `event_legacy_archive`. Unevaluated events resume in the inbound queue; failed inputs remain readable. Old waiting targets move to inboxes. Existing frozen handoffs retain their IDs and payloads, and old Conversation triggers can still read their original Decision batch.

Legacy decided batches preserve their original ID/result with `EventBatch.input: null` when no original snapshot was saved. Previously confirmed handoffs are not replayed. Events with remaining waits report queued while those targets wait in their inboxes; historical receipts remain in the archived records. Legacy actions with unconfirmed receipts remain isolated as `delivery.reason: legacy_receipt_unconfirmed`; neither processing nor explicit retries replays them.

Event acceptance and frozen delivery are exercised in [event-acceptance.integration.test.mjs](../../tests/events/event-acceptance.integration.test.mjs)、[uncertain-delivery.integration.test.mjs](../../tests/execution/uncertain-delivery.integration.test.mjs).

Use public exports and see [Event and Decision](../../docs/api/event-decision.md).

活动列表 `list` 与事件搜索共用按事件发生时间（event.timestamp）倒序、eventId 倒序的稳定分页。先排序再取页，晚入库的旧事件不会挤占最新页；每页仍支持 1–200 条。nextCursor 为不透明的时间/ID 游标，旧的纯 ID 游标会明确拒绝，升级后应重新读取第一页。新事件通过刷新第一页发现，继续旧游标不会重复已经翻过的较新记录。

`ingestBatch` writes one channel batch in a single storage transaction while retaining each event’s identity and timestamp. Decision processing never observes a partially published batch. `ingest` shares this path for one event; expiration and wait routing remain per event.

The host can use `onPersist(tx, record)` to write queue entries for each new event in the same transaction. A failed queue write rolls back the whole batch, so the source can retry it without losing the event or its queue entry.
宿主可注入 decisionEnabled(context)。关闭时保留未判断队列，每条新判断前检查开关；启用后沿既有队列处理。decisionConfigured(context) 返回当前作用域的生效状态。

Decision evaluates candidate targets in sequential groups of at most three, counting Main as one target. Each group receives the shared event facts and its own rules; explicitly targeted events go only to their target group. Results are aggregated in original event/target order after every group succeeds. A failed group leaves the whole attempt pending without partial delivery. See [decision-batching.integration.test.mjs](../../tests/events/decision-batching.integration.test.mjs).

后续目标批次在上下文末尾以“本条事件此前的目标判断结果”逐条列出目标标题和判断值。多事件接口按事件序号分别列出；来源事件标识与目标 ID 继续用于内部关联和交付。

渠道可在 `client.detail.source_conversation` 提供公开的 SourceConversation 结构（保留原有 source_conversation_id），说明原群聊/私聊及消息/话题定位。记忆入口按 app、宿主连接和来源会话区分上下文；来源名称或类型缺失时保持未知。Event.context 进入记忆生成时仍是来源提供的背景，不变成新事件，也不引入额外消息查询。

Decision 在逐目标 do/wait/trash 之外独立判断用户记忆价值（record/trash），使用 USER.md 和已核实企业职责，不要求匹配 Goal。独立 record 不唤醒会话；完整成功后在同一事务写入记忆准入队列。

每批最多三个路由目标，各自回答 do/wait/record。原生 OpenAI Decisions 和 JEV 在事件的最后一个相关目标批次附加一道 record/trash 记忆选择题，复用事件正文与 USER.md，并带入企业资料。此前目标已有 do/wait 时跳过记忆题；本批出现 do/wait 时忽略记忆答案。只有所有目标均选 record 才采用记忆答案。其他 provider 和已有待补判事件沿用独立记忆请求及原路由结果。

可选 `canStartBackground` 在事件判断、inbox 合批和新投递前检查后台准入，独立于 `decisionEnabled` 配置。暂停期间采集和事件落盘继续，恢复后沿原队列处理；已有过期和失败重试规则不变，不增加运行中模型拦截。

## Bounded delivery

Inboxes and frozen queues remain in SQLite. Each tick reads at most 100 target metadata entries, at most 100 inbox metadata entries per page, and at most 10 queue metadata entries per page; bodies are loaded individually only for the current batch or an admitted handoff. Receipt status uses scalar outstanding-work queries, not full queue/body scans. One tick freezes at most ten target batches. A target with any unacknowledged handoff cannot freeze another one. Frozen body creation and inbox removal commit atomically; restarts/retries retain identity and content.

Target cursors rotate, and entries within a target follow oldest-first ordering. Existing `do/wait` judgments remain unchanged; there is no new urgency classifier or feedback-learning model. The Conversation receiver admits an idle target or a steerable background Run; queued work, user Runs, preparing Runs and non-steerable Runs defer the handoff, preventing acknowledgements from accumulating unlimited queued Runs. Two handoffs per tenant/account may run concurrently across Agents; this limit and bounded batching also apply to unlimited budgets. This counts receipt delivery, not all active model Runs.

For the durable handoff see [event-acceptance.integration.test.mjs](../../tests/events/event-acceptance.integration.test.mjs).
