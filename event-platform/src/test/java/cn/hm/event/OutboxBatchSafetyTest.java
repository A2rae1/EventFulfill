package cn.hm.event;

import cn.hm.event.domain.BookingService;
import cn.hm.event.domain.Rows.Outbox;
import cn.hm.event.messaging.*;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.LocalDateTime;
import java.util.*;
import org.apache.rocketmq.client.producer.*;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class OutboxBatchSafetyTest {
  final EventMapper db=mock(EventMapper.class);
  final BookingService booking=mock(BookingService.class);
  final DefaultMQProducer producer=mock(DefaultMQProducer.class);
  final LocalDateTime now=LocalDateTime.of(2026,11,19,10,0);
  final RocketMqAdapter adapter=new RocketMqAdapter(db,booking,mock(EventConsumer.class),new ObjectMapper(),
      mock(ConsumerFailures.class),mock(MessageTracing.class),new SimpleMeterRegistry());

  OutboxBatchSafetyTest() {
    when(booking.now()).thenReturn(now);
    when(db.leaseEvents(anyList(),anyString(),eq(now),any())).thenReturn(1);
    when(db.leasedIds(anyList(),anyString())).thenAnswer(invocation->invocation.getArgument(0));
    ReflectionTestUtils.setField(adapter,"producer",producer);
    ReflectionTestUtils.setField(adapter,"topic","batch-audit");
    ReflectionTestUtils.setField(adapter,"publishBatchSize",32);
  }

  Outbox event(String topic) {
    String id=UUID.randomUUID().toString();
    return new Outbox(id,topic,id,"payload","PENDING",0,now,now,null,null,null,null);
  }

  @Test void uncertainBrokerAcknowledgementRetriesEachOriginalEventAndMarksNoneSent() throws Exception {
    var first=event("ORDER_HELD");var second=event("ORDER_HELD");
    when(db.dispatchable(now)).thenReturn(List.of(first,second));
    when(producer.send(org.mockito.ArgumentMatchers.<Collection<Message>>any())).thenThrow(new org.apache.rocketmq.remoting.exception.RemotingTimeoutException("test-broker",5000));
    adapter.dispatch();
    verify(db,never()).sentEvents(anyList(),anyString());
    for(var event:List.of(first,second))verify(db).retry(eq(event.id()),anyString(),eq("PENDING"),eq("RemotingTimeoutException"),any());
  }

  @Test void delayedMessagesNeverEnterBatchApiAndDbAckFailureRetainsEventIdentity() throws Exception {
    var first=event("ORDER_HELD");var second=event("ORDER_HELD");var deadline=event("ORDER_DEADLINE");
    when(db.dispatchable(now)).thenReturn(List.of(first,second,deadline));
    when(db.order(deadline.aggregateId())).thenReturn(order(now.plusSeconds(60).plusNanos(500000)));
    var ok=new SendResult();ok.setSendStatus(SendStatus.SEND_OK);
    when(producer.send(org.mockito.ArgumentMatchers.<Collection<Message>>any())).thenReturn(ok);
    when(producer.send(any(Message.class))).thenReturn(ok);
    when(db.sentEvents(eq(List.of(first.id(),second.id())),anyString())).thenThrow(new IllegalStateException("DB unavailable"));
    adapter.dispatch();
    var batch=org.mockito.ArgumentCaptor.forClass(Collection.class);
    verify(producer).send(batch.capture());
    assertThat(batch.getValue()).hasSize(2);
    for(Object entry:batch.getValue())assertThat(((Message)entry).getDelayTimeLevel()).isZero();
    var delayed=org.mockito.ArgumentCaptor.forClass(Message.class);
    verify(producer).send(delayed.capture());
    assertThat(delayed.getValue().getKeys()).isEqualTo(deadline.id());
    assertThat(delayed.getValue().getDelayTimeLevel()).isZero();
    assertThat(delayed.getValue().getDeliverTimeMs()).isEqualTo(now.plusSeconds(60).toInstant(java.time.ZoneOffset.UTC).toEpochMilli()+1);
    verify(db).retry(eq(second.id()),anyString(),eq("PENDING"),eq("IllegalStateException"),any());
    verify(db).sentEvents(eq(List.of(deadline.id())),anyString());
  }

  @Test void anEventLeasedByAnotherPublisherIsNotSentOrAcknowledgedByThisPublisher() throws Exception {
    var first=event("ORDER_HELD");var foreign=event("ORDER_HELD");
    when(db.dispatchable(now)).thenReturn(List.of(first,foreign));
    when(db.leasedIds(eq(List.of(first.id(),foreign.id())),anyString())).thenReturn(List.of(first.id()));
    var ok=new SendResult();ok.setSendStatus(SendStatus.SEND_OK);
    when(producer.send(any(Message.class))).thenReturn(ok);
    adapter.dispatch();
    var message=org.mockito.ArgumentCaptor.forClass(Message.class);
    verify(producer).send(message.capture());
    assertThat(message.getValue().getKeys()).isEqualTo(first.id());
    verify(db).sentEvents(eq(List.of(first.id())),anyString());
    verify(producer,never()).send(org.mockito.ArgumentMatchers.<Collection<Message>>any());
  }

  @Test void aLeaseThatExpiredDuringDatabaseWorkIsLeftForRecovery() throws Exception {
    var first = event("ORDER_HELD");
    var keys = List.of(first.id());
    when(booking.now()).thenReturn(now, now, now.plusSeconds(30));
    when(db.dispatchable(now)).thenReturn(List.of(first));
    when(db.leaseEvents(eq(keys), anyString(), eq(now), eq(now.plusSeconds(30)))).thenReturn(1);

    adapter.dispatch();

    verify(producer, never()).send(any(Message.class));
    verify(db, never()).sentEvents(anyList(), anyString());
  }
  cn.hm.event.domain.Rows.Order order(LocalDateTime deadline) {
    return new cn.hm.event.domain.Rows.Order("o","r","s","u","HELD","INITIAL",100,deadline,0);
  }

  @Test void retriedAlreadyDueDeadlineIsImmediateAndNeverGetsAnotherRelativeDelay() throws Exception {
    var e=event("ORDER_DEADLINE");when(db.dispatchable(now)).thenReturn(List.of(e));
    when(db.order(e.aggregateId())).thenReturn(order(now.minusSeconds(1)));
    var ok=new SendResult();ok.setSendStatus(SendStatus.SEND_OK);when(producer.send(any(Message.class))).thenReturn(ok);
    adapter.dispatch();var message=org.mockito.ArgumentCaptor.forClass(Message.class);verify(producer).send(message.capture());
    assertThat(message.getValue().getDelayTimeLevel()).isZero();assertThat(message.getValue().getDeliverTimeMs()).isZero();
    verify(db).sentEvents(eq(List.of(e.id())),anyString());
  }

  @Test void missingDeadlineOrderRetriesInsteadOfPublishingAnUnscheduledEvent() throws Exception {
    var e=event("ORDER_DEADLINE");when(db.dispatchable(now)).thenReturn(List.of(e));
    adapter.dispatch();verify(producer,never()).send(any(Message.class));
    verify(db).retry(eq(e.id()),anyString(),eq("PENDING"),eq("IllegalStateException"),any());
  }

}
