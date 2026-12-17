package cn.hm.event.messaging;

import cn.hm.event.domain.BookingService;
import cn.hm.event.domain.Rows.Outbox;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.*;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="app.messaging",havingValue="rocketmq")
public class RocketMqAdapter {
    private static final org.slf4j.Logger log=org.slf4j.LoggerFactory.getLogger(RocketMqAdapter.class);
    private final EventMapper db; private final BookingService booking; private final EventConsumer handler; private final ObjectMapper json;
    private final DefaultMQProducer producer=new DefaultMQProducer("event-outbox-v1");
    private final DefaultMQPushConsumer consumer=new DefaultMQPushConsumer("event-fulfill-v1");
    private final ConsumerFailures failures;
    private final MessageTracing tracing;private final io.micrometer.core.instrument.MeterRegistry metrics;
    @Value("${ROCKETMQ_NAMESRV:127.0.0.1:19876}") private String namesrv;
    @Value("${app.mq-topic:event_domain_v1}") private String topic;
    @Value("${app.mq-consumer-group:event-fulfill-v1}") private String group;
    @Value("${app.mq-max-retries:5}") private int maxRetries;
    @Value("${app.mq-retry-delay-level:0}") private int retryDelay;
    @Value("${app.mq-publish-batch-size:32}") private int publishBatchSize;
    @Value("${app.mq-consume-batch-size:1}") private int consumeBatchSize;
    @Value("${app.mq-consume-threads-min:2}") private int consumeThreadsMin;
    @Value("${app.mq-consume-threads-max:4}") private int consumeThreadsMax;
    @Value("${app.mq-publisher-enabled:true}") private boolean publisherEnabled = true;
    @Value("${app.mq-consumer-enabled:true}") private boolean consumerEnabled = true;
    private long lastDispatchEnd;
    @Value("${app.mq-database-batch-enabled:true}") private boolean databaseBatchEnabled=true;
    private record Leased(Outbox event, String token, Message message) {}
    private record Delivery(MessageExt message, String id, String topic, String aggregate, String payload) {}
    public RocketMqAdapter(EventMapper db,BookingService booking,EventConsumer handler,ObjectMapper json,ConsumerFailures failures,MessageTracing tracing,io.micrometer.core.instrument.MeterRegistry metrics) {this.db=db;this.booking=booking;this.handler=handler;this.json=json;this.failures=failures;this.tracing=tracing;this.metrics=metrics;}
    @PostConstruct public void start() throws Exception {
        if (publisherEnabled) {
            producer.setNamesrvAddr(namesrv);
            producer.setInstanceName(BookingService.id());
            producer.setSendMsgTimeout(5000);
            producer.setRetryTimesWhenSendFailed(1);
            producer.start();
        }
        if (!consumerEnabled) return;
        int minThreads = Math.max(1, Math.min(32, consumeThreadsMin));
        int maxThreads = Math.max(minThreads, Math.min(32, consumeThreadsMax));
        consumer.setConsumerGroup(group);consumer.setNamesrvAddr(namesrv); consumer.setInstanceName(BookingService.id()); consumer.setConsumeThreadMin(minThreads); consumer.setConsumeThreadMax(maxThreads); consumer.setMaxReconsumeTimes(maxRetries);
        consumer.setConsumeMessageBatchMaxSize(Math.max(1, Math.min(consumeBatchSize, 16)));
        consumer.subscribe(topic,"*");
        consumer.registerMessageListener((MessageListenerConcurrently) this::consumeDeliveries);
        consumer.start();
    }

    private ConsumeConcurrentlyStatus consumeDeliveries(List<MessageExt> messages, ConsumeConcurrentlyContext context) {
        int offset = 0;
        while (offset < messages.size()) {
            List<Delivery> batch = new ArrayList<>();
            try {
                Delivery first = decode(messages.get(offset));
                batch.add(first);
                if (consumeBatchSize > 1 && "BOOKING_ACCEPTED".equals(first.topic())) {
                    for (int i = offset + 1; i < messages.size(); i++) {
                        Delivery next;
                        try {
                            next = decode(messages.get(i));
                        } catch (Exception invalid) {
                            // The invalid delivery will be handled at its own offset.
                            break;
                        }
                        if (!first.topic().equals(next.topic()) || !first.payload().equals(next.payload())) {
                            break;
                        }
                        batch.add(next);
                    }
                }
                consumeBatch(batch);
            } catch (Exception error) {
                if (batch.isEmpty()) {
                    MessageExt failed = messages.get(offset);
                    deliveryFailed(failed.getMsgId(), failed.getReconsumeTimes(), error);
                }
                for (Delivery item : batch) {
                    deliveryFailed(item.id(), item.message().getReconsumeTimes(), error);
                }
                if (retryDelay > 0) context.setDelayLevelWhenNextConsume(retryDelay);
                if (offset == 0) return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                context.setAckIndex(offset - 1);
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
            offset += batch.size();
        }
        return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
    }

    private Delivery decode(MessageExt message) throws java.io.IOException {
        var event = json.readTree(message.getBody());
        String id = event.path("id").asText();
        if (!id.matches("[a-fA-F0-9-]{36}")) throw new IllegalArgumentException("Invalid event identifier");
        return new Delivery(message, id, event.path("topic").asText(), event.path("aggregate").asText(),
            event.path("payload").asText());
    }

    private void consumeBatch(List<Delivery> batch) throws Exception {
        Delivery first = batch.get(0);
        String lane = lane(first.topic());
        long now = booking.now().toInstant(ZoneOffset.UTC).toEpochMilli();
        for (Delivery item : batch) {
            MessageExt message = item.message();
            if (!lane.equals("deadline") && message.getReconsumeTimes() == 0 && message.getStoreTimestamp() > 0) {
                record("ready_to_consumer", lane, Duration.ofMillis(now - message.getStoreTimestamp()));
            }
        }
        long started = System.nanoTime();
        try {
            if (batch.size() > 1) {
                tracing.consumeBatch(
                    batch.stream().map(item -> item.message().getUserProperty("traceparent")).toList(),
                    () -> handler.consumeBookings(first.payload(), batch.stream().map(Delivery::id).toList()));
                metrics.counter("event.mq.booking.coalesced").increment(batch.size() - 1);
            } else {
                tracing.consume(first.message().getUserProperty("traceparent"),
                    () -> handler.consume(first.id(), first.topic(), first.aggregate(), first.payload()));
            }
        } finally {
            Duration elapsed = Duration.ofNanos(System.nanoTime() - started);
            for (Delivery item : batch) record("consumer_transaction", lane, elapsed);
        }
        for (Delivery item : batch) {
            // A diagnostic write happens after the booking and receipt transaction commits.
            try { failures.resolved(group, item.id()); }
            catch (RuntimeException error) {
                metrics.counter("event.mq.diagnostics", "result", "resolve_deferred").increment();
                log.warn("consumer_diagnostics_deferred event={} type={}", item.id(), error.getClass().getSimpleName());
            }
            metrics.counter("event.mq.deliveries", "result", "ok").increment();
        }
    }

    private void deliveryFailed(String eventId, int reconsumeTimes, Exception error) {
        try { failures.failed(group, eventId, reconsumeTimes, error); }
        catch (RuntimeException ignored) { /* RocketMQ still retries when diagnostics are unavailable. */ }
        metrics.counter("event.mq.deliveries", "result", "retry").increment();
    }
    @Scheduled(fixedDelay=700,scheduler="outboxScheduler") public void dispatch() {
        if (!publisherEnabled) return;
        if (lastDispatchEnd != 0) {
            publishPhase("scheduler_gap", lastDispatchEnd);
        }
        long tickStart = System.nanoTime();
        try {
            long queryStart = System.nanoTime();
            List<Outbox> candidates;
            try {
                candidates = db.dispatchable(booking.now());
            } finally {
                publishPhase("select", queryStart);
            }
            metrics.counter("event.outbox.scan", "result",
                candidates.isEmpty() ? "empty" : candidates.size() == EventMapper.OUTBOX_SCAN_LIMIT ? "full" : "partial")
                .increment();
            publishCandidates(candidates);
        } finally {
            publishPhase("tick", tickStart);
            lastDispatchEnd = System.nanoTime();
        }
    }

    private void publishCandidates(List<Outbox> candidates) {
        var batch = new ArrayList<Outbox>();
        int size = Math.max(1, Math.min(32, publishBatchSize));
        for(Outbox e:candidates) {
            if (e.topic().equals("ORDER_DEADLINE") || batch.size() >= size) {
                leaseAndPublish(batch);
                batch.clear();
            }
            if (e.topic().equals("ORDER_DEADLINE")) leaseAndPublish(List.of(e));
            else batch.add(e);
        }
        leaseAndPublish(batch);
    }

    private void publishPhase(String phase, long started) {
        metrics.timer("event.outbox.phase", "phase", phase)
            .record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    }

    private static String lane(String topic) {
        return switch (topic) {
            case "BOOKING_ACCEPTED" -> "allocation";
            case "ORDER_DEADLINE" -> "deadline";
            default -> "notification";
        };
    }

    private void record(String stage, String lane, Duration duration) {
        if (!duration.isNegative()) metrics.timer("event.delivery.stage", "stage", stage, "lane", lane)
            .record(duration.toNanos(), TimeUnit.NANOSECONDS);
    }

    private void leaseAndPublish(List<Outbox> events) {
        if (events.isEmpty()) return;
        String token = BookingService.id();
        var now = booking.now();
        var leaseUntil = now.plusSeconds(30);
        var ids = events.stream().map(Outbox::id).toList();
        var owned = new java.util.HashSet<String>();
        long leaseStarted = System.nanoTime();
        try {
            if (databaseBatchEnabled) {
                long updateStarted = System.nanoTime();
                int claimed;
                try {
                    metrics.counter("event.outbox.store.requests").increment();
                    claimed = db.leaseEvents(ids, token, now, leaseUntil);
                } finally {
                    publishPhase("lease_update", updateStarted);
                }
                if (claimed == 0) return;
                // Concurrent publishers can win different subsets. Send only rows whose current lease is ours.
                long readStarted = System.nanoTime();
                try {
                    metrics.counter("event.outbox.store.requests").increment();
                    owned.addAll(db.leasedIds(ids, token));
                } finally {
                    publishPhase("lease_read", readStarted);
                }
            } else {
                for (String id:ids) {
                    metrics.counter("event.outbox.store.requests").increment();
                    if (db.leaseEvent(id, token, now, leaseUntil) == 1) owned.add(id);
                }
            }
        } finally {
            publishPhase("lease", leaseStarted);
        }
        var messages = new ArrayList<Leased>();
        for (Outbox e : events) {
            if (!owned.contains(e.id())) continue;
            try {
                byte[] body=json.writeValueAsBytes(Map.of("id",e.id(),"topic",e.topic(),"aggregate",e.aggregateId(),"payload",e.payload()));
                Message m=new Message(topic,e.topic(),e.id(),body);
                if(e.traceParent()!=null)m.putUserProperty("traceparent",e.traceParent());
                if(e.topic().equals("ORDER_DEADLINE")) {
                    var order=db.order(e.aggregateId());
                    if(order==null)throw new IllegalStateException("Deadline order not found");
                    // Retry/backoff must never move the original business deadline.
                    // An already-due event is delivered immediately, not delayed again.
                    if(order.expiresAt().isAfter(booking.now())) {
                        var deadline=order.expiresAt().toInstant(java.time.ZoneOffset.UTC);
                        long millis=deadline.toEpochMilli();
                        // SQL preserves microseconds; do not round a deadline earlier.
                        if(deadline.getNano()%1_000_000!=0)millis++;
                        m.setDeliverTimeMs(millis);
                    }
                }
                messages.add(new Leased(e,token,m));
            } catch(Exception ex) {
                retry(e, token, ex);
            }
        }
        if (booking.now().isBefore(leaseUntil)) publish(messages);
    }

    private void publish(List<Leased> batch) {
        if (batch.isEmpty()) return;
        try {
            metrics.counter("event.outbox.send.requests").increment();
            var sendStartedAt = booking.now();
            long started = System.nanoTime();
            SendResult response;
            try {
                response = batch.size() == 1
                    ? producer.send(batch.get(0).message())
                    : producer.send(batch.stream().map(Leased::message).toList());
            } finally {
                publishPhase("send", started);
            }
            if (response.getSendStatus() != SendStatus.SEND_OK)
                throw new IllegalStateException("Broker did not durably acknowledge");
            Duration sendDuration = Duration.ofNanos(System.nanoTime() - started);
            for (var item : batch) {
                String lane = lane(item.event().topic());
                record("outbox_to_publish", lane, Duration.between(item.event().createdAt(), sendStartedAt));
                record("publish_ack", lane, sendDuration);
            }
            int acknowledged=0;
            long confirmStarted = System.nanoTime();
            try {
                if (databaseBatchEnabled) {
                    metrics.counter("event.outbox.store.requests").increment();
                    acknowledged=db.sentEvents(batch.stream().map(item->item.event().id()).toList(),batch.get(0).token());
                } else {
                    for(var item:batch) {
                        metrics.counter("event.outbox.store.requests").increment();
                        acknowledged+=db.sent(item.event().id(),item.token());
                    }
                }
            } finally {
                publishPhase("confirm", confirmStarted);
            }
            metrics.counter("event.outbox.publishes", "result", "ok").increment(acknowledged);
            if (acknowledged < batch.size()) metrics.counter("event.outbox.publishes","result","fenced").increment(batch.size()-acknowledged);
        } catch (Exception error) {
            // Any uncertain send is retried by identity; consumer receipts protect effects.
            // The SENDING status fence prevents retrying rows already marked SENT.
            for (var leased : batch) retry(leased.event(), leased.token(), error);
        }
    }


    private void retry(Outbox event, String token, Exception error) {
        db.retry(event.id(), token, event.attempts() >= 9 ? "DEAD" : "PENDING",
            error.getClass().getSimpleName(), booking.now().plusSeconds(Math.min(60, 1L << Math.min(event.attempts(), 6))));
        metrics.counter("event.outbox.publishes", "result", event.attempts() >= 9 ? "dead" : "retry").increment();
    }
    @PreDestroy public void stop() {
        if (consumerEnabled) consumer.shutdown();
        if (publisherEnabled) producer.shutdown();
    }
}
