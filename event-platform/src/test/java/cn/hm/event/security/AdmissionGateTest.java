package cn.hm.event.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import cn.hm.event.domain.DomainException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

class AdmissionGateTest {
  @Test
  void bookingCapacityRejectionDoesNotRunWorkAndAnExceptionReleasesItsPermit() throws Exception {
    var metrics = new SimpleMeterRegistry();
    var gate = new AdmissionGate(mock(StringRedisTemplate.class), metrics, false, 0, 1);
    var active = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var executor = Executors.newSingleThreadExecutor();
    try {
      var first = executor.submit(() -> gate.withinBookingLimit(() -> {
        active.countDown();
        try {
          if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("Permit not released");
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError(e);
        }
        throw new IllegalStateException("test failure");
      }));
      assertThat(active.await(5, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(() -> gate.withinBookingLimit(() -> {
        throw new AssertionError("Rejected work ran");
      })).isInstanceOfSatisfying(DomainException.class, e -> assertThat(e.code()).isEqualTo("ADMISSION_BUSY"));
      release.countDown();
      assertThatThrownBy(() -> first.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(IllegalStateException.class);
      assertThat(gate.withinBookingLimit(() -> "accepted")).isEqualTo("accepted");
      assertThat(metrics.get("event.booking.rejected").tag("reason", "capacity").counter().count()).isEqualTo(1.0);
    } finally {
      release.countDown();
      executor.shutdownNow();
      metrics.close();
    }
  }

  @Test
  void bookingCannotQueueBehindRedisAndTimeoutReleasesThePermit() throws Exception {
    var redis = mock(StringRedisTemplate.class);
    var metrics = new SimpleMeterRegistry();
    var gate = new AdmissionGate(redis, metrics, true, 1, 0);
    var entered = new CountDownLatch(1);
    var unblock = new CountDownLatch(1);
    when(redis.execute(ArgumentMatchers.<RedisScript<Long>>any(), anyList(), eq("20"), eq("10000")))
        .thenAnswer(call -> {
          entered.countDown();
          if (!unblock.await(5, TimeUnit.SECONDS)) throw new AssertionError("Redis test not released");
          throw new QueryTimeoutException("injected timeout");
        })
        .thenReturn(1L, 0L);
    var executor = Executors.newSingleThreadExecutor();
    try {
      var first = executor.submit(() -> expect(gate, "booking:first", "ADMISSION_UNAVAILABLE"));
      assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
      expect(gate, "booking:queued", "ADMISSION_BUSY");
      unblock.countDown();
      first.get(5, TimeUnit.SECONDS);
      gate.check("booking:retry", 20, 10000);
      expect(gate, "booking:limited", "RATE_LIMITED");
      assertThat(metrics.get("event.admission.check").tag("outcome", "redis_timeout").timer().count())
          .isEqualTo(1);
    } finally {
      unblock.countDown();
      executor.shutdownNow();
      metrics.close();
    }
  }

  private static void expect(AdmissionGate gate, String dimension, String code) {
    assertThatThrownBy(() -> gate.check(dimension, 20, 10000))
        .isInstanceOfSatisfying(DomainException.class, error -> assertThat(error.code()).isEqualTo(code));
  }
}
