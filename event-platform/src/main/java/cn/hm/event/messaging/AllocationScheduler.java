package cn.hm.event.messaging;

import cn.hm.event.domain.BookingService;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * MQ acknowledges a durable scheduling obligation and its own receipt together.
 * A separate fenced transaction performs allocation. Wakeups may coalesce; booking
 * identities and FIFO inventory decisions remain in MySQL.
 */
@Component
public class AllocationScheduler {
  private final JdbcTemplate db;
  private final BookingService booking;
  private final TransactionTemplate tx;
  private final MeterRegistry metrics;
  private final boolean enabled;
  private final Semaphore slots = new Semaphore(4);
  private final ExecutorService workers = Executors.newFixedThreadPool(4);

  public record Claim(String session, String worker, long epoch, long target) {}

  public AllocationScheduler(JdbcTemplate db, BookingService booking, TransactionTemplate tx,
      MeterRegistry metrics, @Value("${app.booking-durable-scheduler:false}") boolean enabled) {
    this.db = db; this.booking = booking; this.tx = tx; this.metrics = metrics; this.enabled = enabled;
  }

  public boolean enabled() { return enabled; }

  /** Caller transaction includes consumer_receipt; no ACK without this write. */
  public void signal(String session) {
    db.update("INSERT INTO allocation_lane(session_id,requested_version,updated) VALUES(?,1,?)"
        + " ON DUPLICATE KEY UPDATE requested_version=requested_version+1,updated=VALUES(updated)",
        session, System.currentTimeMillis());
    metrics.counter("event.allocation.signals").increment();
  }

  public Claim claim(String session) {
    return tx.execute(status -> {
      long now = System.currentTimeMillis();
      String worker = UUID.randomUUID().toString();
      int changed = db.update("UPDATE allocation_lane SET epoch=epoch+1,worker=?,lease_until=?"
          + " WHERE session_id=? AND requested_version>completed_version AND lease_until<? AND next_attempt<=?",
          worker, now + 30_000, session, now, now);
      if (changed == 0) return null;
      var row = db.queryForMap("SELECT epoch,requested_version FROM allocation_lane WHERE session_id=?", session);
      return new Claim(session, worker, ((Number) row.get("epoch")).longValue(),
          ((Number) row.get("requested_version")).longValue());
    });
  }

  public boolean process(Claim claim) {
    return Boolean.TRUE.equals(tx.execute(status -> {
      var row = db.queryForMap("SELECT * FROM allocation_lane WHERE session_id=? FOR UPDATE", claim.session());
      if (!Objects.equals(row.get("worker"), claim.worker())
          || ((Number) row.get("epoch")).longValue() != claim.epoch()
          || ((Number) row.get("lease_until")).longValue() < System.currentTimeMillis()) return false;
      boolean more = booking.allocateScheduled(claim.session());
      // A new signal after claim remains pending; another batch is also durable
      // even if the original wakeup messages have already been acknowledged.
      db.update("UPDATE allocation_lane SET completed_version=?,worker=NULL,lease_until=0,updated=?"
          + " WHERE session_id=?",
          more ? ((Number) row.get("completed_version")).longValue() : claim.target(),
          System.currentTimeMillis(), claim.session());
      metrics.counter("event.allocation.passes").increment();
      return true;
    }));
  }

  @Scheduled(fixedDelayString="${app.booking-scheduler-poll-ms:50}")
  public void poll() {
    if (!enabled) return;
    long now = System.currentTimeMillis();
    for (String session : db.queryForList("SELECT session_id FROM allocation_lane"
        + " WHERE requested_version>completed_version AND lease_until<? AND next_attempt<=?"
        + " ORDER BY updated LIMIT 8", String.class, now, now)) {
      if (!slots.tryAcquire()) break;
      try {
        workers.execute(() -> {
          Claim claim = null;
          try {
            claim = claim(session);
            if (claim != null) process(claim);
          } catch (RuntimeException failure) {
            metrics.counter("event.allocation.failures").increment();
            if (claim != null)
              db.update("UPDATE allocation_lane SET lease_until=0,next_attempt=?"
                  + " WHERE session_id=? AND epoch=? AND worker=?",
                  System.currentTimeMillis() + 500, session, claim.epoch(), claim.worker());
          } finally {
            slots.release();
          }
        });
      } catch (RejectedExecutionException closing) {
        slots.release();
        break;
      }
    }
  }

  @PreDestroy public void close() { workers.shutdownNow(); }
}
