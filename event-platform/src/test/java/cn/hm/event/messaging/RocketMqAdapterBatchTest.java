package cn.hm.event.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import cn.hm.event.domain.BookingService;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class RocketMqAdapterBatchTest {
  @Test
  void acknowledgesOnlyCommittedPrefixWhenNextGroupFails() throws Exception {
    var handler = mock(EventConsumer.class);
    var booking = mock(BookingService.class);
    when(booking.now()).thenReturn(LocalDateTime.of(2026, 11, 30, 10, 0));
    var tracing = mock(MessageTracing.class);
    doAnswer(call -> {
      call.<MessageTracing.Work>getArgument(1).run();
      return null;
    }).when(tracing).consumeBatch(any(), any());
    doAnswer(call -> {
      call.<MessageTracing.Work>getArgument(1).run();
      return null;
    }).when(tracing).consume(any(), any());
    var json = new ObjectMapper();
    var adapter = new RocketMqAdapter(mock(EventMapper.class), booking, handler, json,
        mock(ConsumerFailures.class), tracing, new SimpleMeterRegistry());
    ReflectionTestUtils.setField(adapter, "consumeBatchSize", 16);

    String first = UUID.randomUUID().toString();
    String second = UUID.randomUUID().toString();
    String deadline = UUID.randomUUID().toString();
    String fourth = UUID.randomUUID().toString();
    doThrow(new IllegalStateException("isolated failure"))
        .when(handler).consume(deadline, "ORDER_DEADLINE", deadline, "session");
    var deliveries = List.of(message(json, first, "BOOKING_ACCEPTED"),
        message(json, second, "BOOKING_ACCEPTED"), message(json, deadline, "ORDER_DEADLINE"),
        message(json, fourth, "BOOKING_ACCEPTED"));
    var context = new ConsumeConcurrentlyContext(new MessageQueue("events", "test-broker", 0));

    ConsumeConcurrentlyStatus status = ReflectionTestUtils.invokeMethod(adapter, "consumeDeliveries", deliveries, context);

    assertThat(status).isEqualTo(ConsumeConcurrentlyStatus.CONSUME_SUCCESS);
    assertThat(context.getAckIndex()).isEqualTo(1);
    verify(handler).consumeBookings("session", List.of(first, second));
    verify(handler).consume(deadline, "ORDER_DEADLINE", deadline, "session");
    verifyNoMoreInteractions(handler);
  }

  private static MessageExt message(ObjectMapper json, String id, String topic) throws Exception {
    var delivery = new MessageExt();
    delivery.setBody(json.writeValueAsBytes(Map.of("id", id, "topic", topic, "aggregate", id,
        "payload", "session")));
    return delivery;
  }
}
