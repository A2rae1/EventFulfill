package cn.hm.event;

import static org.assertj.core.api.Assertions.*;

import cn.hm.event.domain.*;
import cn.hm.event.messaging.*;
import cn.hm.event.persistence.EventMapper;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;

// Manual claims must not race the poller exercised by RocketMqIntegrationTest.
@SpringBootTest(properties = "app.booking-durable-scheduler=false")
@ActiveProfiles("test")
class AllocationSchedulerTest {
  @Autowired BookingService booking;
  @Autowired EventMapper mapper;
  @Autowired JdbcTemplate db;
  @Autowired AllocationScheduler lanes;
  @Autowired TransactionTemplate tx;
  @Autowired io.micrometer.core.instrument.MeterRegistry metrics;

  @Test void receiptAndSignalRollbackTogetherThenRecoverWithoutRedelivery() throws Exception {
    String session = session();
    String request = booking.submit("recovery-user", session, UUID.randomUUID().toString()).id();
    String event = UUID.randomUUID().toString();
    var first = new AllocationScheduler(db, booking, tx, metrics, true);
    var consumer = new EventConsumer(mapper, booking, first);
    try {
      tx.executeWithoutResult(status -> {
        consumer.consumeBookings(session, List.of(event, event));
        assertThat(mapper.received("rocketmq", event)).isOne();
        status.setRollbackOnly();
      });
      assertThat(mapper.received("rocketmq", event)).isZero();
      assertThat(first.claim(session)).isNull();
      tx.executeWithoutResult(status -> consumer.consumeBookings(session, List.of(event)));
      tx.executeWithoutResult(status -> consumer.consumeBookings(session, List.of(event)));
      assertThat(mapper.received("rocketmq", event)).isOne();
      assertThat(mapper.request(request).status()).isEqualTo("ACCEPTED");
      var abandoned = first.claim(session);
      assertThat(abandoned.target()).isEqualTo(1L);
      assertThat(lanes.claim(session)).isNull();
      first.close();
      db.update("UPDATE allocation_lane SET lease_until=0 WHERE session_id=?", session);
      var takeover = lanes.claim(session);
      assertThat(takeover.epoch()).isGreaterThan(abandoned.epoch());
      assertThat(lanes.process(abandoned)).isFalse();
      tx.executeWithoutResult(status -> {
        assertThat(lanes.process(takeover)).isTrue();
        assertThat(mapper.request(request).status()).isEqualTo("HELD");
        status.setRollbackOnly();
      });
      assertThat(mapper.request(request).status()).isEqualTo("ACCEPTED");
      assertThat(mapper.session(session).used()).isZero();
      assertThat(lanes.process(takeover)).isTrue();
      assertThat(lanes.process(takeover)).isFalse();
      assertThat(lanes.claim(session)).isNull();
      assertThat(mapper.session(session).used()).isOne();
      assertThat(db.queryForObject("SELECT COUNT(*) FROM booking_order WHERE request_id=?", Integer.class, request)).isOne();
    } finally {
      first.close();
    }
  }

  private String session() {
    var activity = booking.createActivity("lane-owner", "lane test", "");
    var session = booking.createSession("lane-owner", activity.id(), "lane test", 2, 0, 3600);
    return booking.publish("lane-owner", session.id()).id();
  }

  @Test void coalescedWakeupsDrainAllBatchesWithoutContinuationMessages() {
    String session = session();
    var requests = new ArrayList<String>();
    for (int i = 0; i < 75; i++) {
      requests.add(booking.submit("lane-user-" + i, session, UUID.randomUUID().toString()).id());
      tx.executeWithoutResult(s -> lanes.signal(session));
    }
    assertThat(db.queryForObject("SELECT COUNT(*) FROM allocation_lane WHERE session_id=?", Integer.class, session)).isEqualTo(1);
    int passes = 0;
    AllocationScheduler.Claim claim;
    while ((claim = lanes.claim(session)) != null) {
      assertThat(lanes.process(claim)).isTrue();
      assertThat(++passes).isLessThan(5);
    }
    assertThat(passes).isEqualTo(3);
    assertThat(mapper.session(session).used()).isEqualTo(2);
    for (int i = 0; i < 75; i++)
      assertThat(mapper.request(requests.get(i)).status()).isEqualTo(i < 2 ? "HELD" : "WAITING");
  }

  @Test void signalAfterClaimIsNotLostAndExpiredOwnerCannotExecute() {
    String session = session();
    tx.executeWithoutResult(s -> lanes.signal(session));
    var old = lanes.claim(session);
    tx.executeWithoutResult(s -> lanes.signal(session));
    assertThat(lanes.process(old)).isTrue();
    assertThat(lanes.claim(session)).isNotNull();
    db.update("UPDATE allocation_lane SET lease_until=0 WHERE session_id=?", session);
    var replacement = lanes.claim(session);
    assertThat(replacement).isNotNull();
    assertThat(lanes.process(old)).isFalse();
    assertThat(lanes.process(replacement)).isTrue();
    assertThat(lanes.claim(session)).isNull();
  }

  @Test void paymentReplayAndCancellationPreserveFifoAcrossCompetingWorkers() throws Exception {
    var activity = booking.createActivity("lane-owner", "mixed", "");
    var slot = booking.createSession("lane-owner", activity.id(), "mixed", 2, 500, 3600);
    String session = booking.publish("lane-owner", slot.id()).id();
    var ids = new ArrayList<String>();
    for (String actor : List.of("a", "b", "c", "d")) {
      ids.add(booking.submit(actor, session, UUID.randomUUID().toString()).id());
    }
    tx.executeWithoutResult(s -> lanes.signal(session));
    assertThat(lanes.process(lanes.claim(session))).isTrue();
    String paid = mapper.request(ids.get(0)).orderId();
    String event = UUID.randomUUID().toString();
    booking.payment(event, paid, 500);
    booking.payment(event, paid, 500);
    booking.cancelOrder("b", mapper.request(ids.get(1)).orderId());
    var newcomer = booking.submit("e", session, UUID.randomUUID().toString());
    tx.executeWithoutResult(s -> lanes.signal(session));
    var other = new AllocationScheduler(db, booking, tx, metrics, true);
    var pool = java.util.concurrent.Executors.newFixedThreadPool(2);
    var start = new java.util.concurrent.CyclicBarrier(2);
    try {
      var claims = List.of(lanes, other).stream().map(worker -> pool.submit(() -> {
        start.await(5, java.util.concurrent.TimeUnit.SECONDS);
        return worker.claim(session);
      })).toList();
      var left = claims.get(0).get(10, java.util.concurrent.TimeUnit.SECONDS);
      var right = claims.get(1).get(10, java.util.concurrent.TimeUnit.SECONDS);
      assertThat((left == null) ^ (right == null)).isTrue();
      assertThat(left != null ? lanes.process(left) : other.process(right)).isTrue();
    } finally {
      pool.shutdownNow();
      other.close();
    }
    assertThat(mapper.session(session).used()).isEqualTo(2);
    assertThat(mapper.request(ids.get(2)).status()).isEqualTo("HELD");
    assertThat(mapper.request(ids.get(3)).status()).isEqualTo("WAITING");
    assertThat(mapper.request(newcomer.id()).status()).isEqualTo("WAITING");
    assertThat(booking.ticket("a", paid)).isNotNull();
    assertThat(lanes.claim(session)).isNull();
  }

  @Test void rollbackDoesNotLeaveADurableWakeup() {
    String session = session();
    tx.executeWithoutResult(s -> { lanes.signal(session); s.setRollbackOnly(); });
    assertThat(lanes.claim(session)).isNull();
  }
}
