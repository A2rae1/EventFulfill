package cn.hm.event.messaging;

import static org.mockito.Mockito.*;

import cn.hm.event.domain.BookingService;
import cn.hm.event.persistence.EventMapper;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class SettledBookingWakeupTest {
  @Test
  void staleIndividualWakeupStillReceivesReceiptButContinuationStillAllocates() throws Exception {
    var db = mock(EventMapper.class);
    var booking = mock(BookingService.class);
    var consumer = new EventConsumer(db, booking);
    var now = LocalDateTime.of(2026, 1, 1, 0, 0);
    when(booking.now()).thenReturn(now);
    ReflectionTestUtils.setField(consumer, "skipSettledBookingWakeup", true);
    when(db.redundantBookingWakeup("settled", "session")).thenReturn(true);

    consumer.consume("settled-event", "BOOKING_ACCEPTED", "settled", "session");

    verify(booking, never()).allocate("session");
    verify(db).receipt("rocketmq", "settled-event", now);

    consumer.consume("continuation", "BOOKING_ACCEPTED", "session", "session");
    consumer.consume("unproven-event", "BOOKING_ACCEPTED", "missing", "session");

    verify(db, never()).redundantBookingWakeup("session", "session");
    verify(booking, times(2)).allocate("session");
    verify(db).receipt("rocketmq", "continuation", now);
    verify(db).receipt("rocketmq", "unproven-event", now);
  }
}
