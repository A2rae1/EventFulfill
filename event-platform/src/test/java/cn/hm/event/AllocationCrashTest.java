package cn.hm.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import cn.hm.event.domain.BookingService;
import cn.hm.event.messaging.AllocationScheduler;
import cn.hm.event.persistence.EventMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named="EVENT_LANE_CRASH_IT",matches="true")
@ActiveProfiles({"test","mysql-it"})
@SpringBootTest(properties={"app.messaging=rocketmq","app.jobs-enabled=false",
    "app.mq-topic=lane_crash_it","app.mq-consumer-group=lane-crash-it",
    "app.booking-durable-scheduler=true","app.booking-scheduler-poll-ms=3600000",
    "spring.datasource.url=" + AllocationCrashTest.URL})
class AllocationCrashTest {
  static final String URL = "jdbc:mysql://127.0.0.1:13406/eventfulfill_mq_it?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true";
  @Autowired BookingService booking;
  @Autowired EventMapper mapper;
  @Autowired JdbcTemplate db;
  @Autowired AllocationScheduler scheduler;

  public static void main(String[] args) throws Exception {
    var source = new DriverManagerDataSource(URL, "eventfulfill", System.getenv("EVENT_DB_PASSWORD"));
    var tx = new TransactionTemplate(new DataSourceTransactionManager(source));
    // Only the claim runs in this JVM; the parent executes the real allocation after takeover.
    var metrics = new SimpleMeterRegistry();
    var child = new AllocationScheduler(new JdbcTemplate(source), null, tx, metrics, true);
    try {
      if (child.claim(args[0]) == null) throw new IllegalStateException("No claim");
      Thread.sleep(60000);
    } finally {
      child.close();
      metrics.close();
    }
  }

  @Test void recoverAfterWorkerDeathWithoutAnotherWakeup() throws Exception {
    var activity = booking.createActivity("owner", "crash", "");
    var session = booking.createSession("owner", activity.id(), "crash", 1, 0, 600).id();
    booking.publish("owner", session);
    var request = booking.submit("crash-user", session, UUID.randomUUID().toString()).id();
    var event = db.queryForObject("SELECT id FROM outbox_event WHERE aggregate_id=? AND topic='BOOKING_ACCEPTED'", String.class, request);
    await().atMost(Duration.ofSeconds(45)).until(() -> mapper.received("rocketmq", event) == 1);
    assertThat(mapper.request(request).status()).isEqualTo("ACCEPTED");
    var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Xmx96m", "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
        AllocationCrashTest.class.getName(), session).inheritIO().start();
    try {
      await().atMost(Duration.ofSeconds(20)).until(() -> !child.isAlive() || db.queryForObject(
          "SELECT epoch FROM allocation_lane WHERE session_id=?", Long.class, session) == 1);
      assertThat(child.isAlive()).isTrue();
    } finally {
      child.destroyForcibly();
      assertThat(child.waitFor(10, TimeUnit.SECONDS)).isTrue();
    }
    assertThat(scheduler.claim(session)).isNull();
    assertThat(mapper.request(request).status()).isEqualTo("ACCEPTED");
    await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofMillis(300)).until(() -> {
      scheduler.poll();
      return mapper.request(request).status().equals("HELD");
    });
    assertThat(db.queryForObject("SELECT COUNT(*) FROM allocation_lane WHERE session_id=? AND epoch=2 AND requested_version=1 AND completed_version=1", Integer.class, session)).isOne();
    assertThat(db.queryForObject("SELECT COUNT(*) FROM booking_order WHERE request_id=?", Integer.class, request)).isOne();
    assertThat(mapper.session(session).used()).isOne();
    assertThat(mapper.received("rocketmq", event)).isOne();
  }
}
