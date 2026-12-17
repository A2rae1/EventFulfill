package cn.hm.event.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import cn.hm.event.domain.Rows.Booking;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class BookingIntakeTest {
  @Test
  void saturatedBatchQueueUsesTheDurableIndividualPath() {
    var service = mock(BookingService.class);
    var meters = new SimpleMeterRegistry();
    var intake = new BookingIntake(service, meters, 16, 1);
    var saturated = mock(ArrayBlockingQueue.class);
    when(saturated.offer(any())).thenReturn(false);
    ReflectionTestUtils.setField(intake, "queues", List.of(saturated));
    var accepted = new Booking(1, "booking", "session", "user", "key", "ACCEPTED",
        null, LocalDateTime.of(2026, 1, 1, 0, 0));
    when(service.submit("user", "session", "key")).thenReturn(accepted);

    try {
      assertThat(intake.submit("user", "session", "key")).isEqualTo(accepted);
      verify(service).submit("user", "session", "key");
      assertThat(meters.get("event.booking.intake.bypassed").tag("reason", "queue_full")
          .counter().count()).isEqualTo(1);
    } finally {
      intake.close();
      meters.close();
    }
  }
}
