package cn.hm.event.messaging;

import cn.hm.event.domain.BookingService;
import cn.hm.event.domain.Rows.Outbox;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.*;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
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
    @Value("${app.mq-database-batch-enabled:true}") private boolean databaseBatchEnabled=true;
    private record Leased(Outbox event, String token, Message message) {}
    public RocketMqAdapter(EventMapper db,BookingService booking,EventConsumer handler,ObjectMapper json,ConsumerFailures failures,MessageTracing tracing,io.micrometer.core.instrument.MeterRegistry metrics) {this.db=db;this.booking=booking;this.handler=handler;this.json=json;this.failures=failures;this.tracing=tracing;this.metrics=metrics;}
    @PostConstruct public void start() throws Exception {
        producer.setNamesrvAddr(namesrv); producer.setInstanceName(BookingService.id()); producer.setSendMsgTimeout(5000); producer.setRetryTimesWhenSendFailed(1); producer.start();
        consumer.setConsumerGroup(group);consumer.setNamesrvAddr(namesrv); consumer.setInstanceName(BookingService.id()); consumer.setConsumeThreadMin(2); consumer.setConsumeThreadMax(4); consumer.setMaxReconsumeTimes(maxRetries);
        consumer.subscribe(topic,"*");
        consumer.registerMessageListener((MessageListenerConcurrently)(messages,context)->{
            for(var message:messages) {
                String eventId=message.getMsgId();
                try {
                    var e=json.readTree(message.getBody());
                    eventId=e.path("id").asText();
                    if(!eventId.matches("[a-fA-F0-9-]{36}"))throw new IllegalArgumentException("Invalid event identifier");
                    tracing.consume(message.getUserProperty("traceparent"),()->handler.consume(e.path("id").asText(),e.path("topic").asText(),e.path("aggregate").asText(),e.path("payload").asText()));
                    // The inbox and business transaction already committed. Diagnostic
                    // storage must not turn success into retries or eventual dead letters.
                    try {failures.resolved(group,eventId);}
                    catch(RuntimeException diagnosticError) {
                        metrics.counter("event.mq.diagnostics","result","resolve_deferred").increment();
                        log.warn("consumer_diagnostics_deferred event={} type={}",eventId,diagnosticError.getClass().getSimpleName());
                    }
                    metrics.counter("event.mq.deliveries","result","ok").increment();
                } catch(Exception ex) {
                    try{failures.failed(group,eventId,message.getReconsumeTimes(),ex);}catch(Exception ignored){/* Business failure must still be retried if diagnostics storage is unavailable. */}
                    if(retryDelay>0)context.setDelayLevelWhenNextConsume(retryDelay);
                    metrics.counter("event.mq.deliveries","result","retry").increment();
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        }); consumer.start();
    }
    @Scheduled(fixedDelay=700,scheduler="outboxScheduler") public void dispatch() {
        var batch = new ArrayList<Outbox>();
        int size = Math.max(1, Math.min(32, publishBatchSize));
        for(Outbox e:db.dispatchable(booking.now())) {
            if (e.topic().equals("ORDER_DEADLINE") || batch.size() >= size) {
                leaseAndPublish(batch);
                batch.clear();
            }
            if (e.topic().equals("ORDER_DEADLINE")) leaseAndPublish(List.of(e));
            else batch.add(e);
        }
        leaseAndPublish(batch);
    }

    private void leaseAndPublish(List<Outbox> events) {
        if (events.isEmpty()) return;
        String token = BookingService.id();
        var now = booking.now();
        var ids = events.stream().map(Outbox::id).toList();
        var owned = new java.util.HashSet<String>();
        if (databaseBatchEnabled) {
            metrics.counter("event.outbox.store.requests").increment();
            if (db.leaseEvents(ids,token,now,now.plusSeconds(30)) == 0) return;
            // Concurrent publishers can win different subsets. Send only rows whose
            // current lease is ours, never the original candidate list unconditionally.
            metrics.counter("event.outbox.store.requests").increment();
            owned.addAll(db.leasedIds(ids,token));
        } else {
            for (String id:ids) {
                metrics.counter("event.outbox.store.requests").increment();
                if (db.leaseEvent(id,token,now,now.plusSeconds(30)) == 1) owned.add(id);
            }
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
        publish(messages);
    }

    private void publish(List<Leased> batch) {
        if (batch.isEmpty()) return;
        try {
            metrics.counter("event.outbox.send.requests").increment();
            var response = batch.size() == 1
                ? producer.send(batch.get(0).message())
                : producer.send(batch.stream().map(Leased::message).toList());
            if (response.getSendStatus() != SendStatus.SEND_OK)
                throw new IllegalStateException("Broker did not durably acknowledge");
            int acknowledged=0;
            if (databaseBatchEnabled) {
                metrics.counter("event.outbox.store.requests").increment();
                acknowledged=db.sentEvents(batch.stream().map(item->item.event().id()).toList(),batch.get(0).token());
            } else {
                for(var item:batch) {
                    metrics.counter("event.outbox.store.requests").increment();
                    acknowledged+=db.sent(item.event().id(),item.token());
                }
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
    @PreDestroy public void stop() { consumer.shutdown(); producer.shutdown(); }
}
