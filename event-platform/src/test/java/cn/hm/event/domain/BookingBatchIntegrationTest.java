package cn.hm.event.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import cn.hm.event.domain.BookingService.BookingIntent;
import cn.hm.event.domain.Rows.Booking;
import cn.hm.event.domain.Rows.Outbox;
import cn.hm.event.persistence.EventMapper;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = "spring.datasource.url=jdbc:h2:mem:intake_batch;MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE")
@ActiveProfiles("test")
class BookingBatchIntegrationTest {
  @Autowired BookingService booking;
  @Autowired EventMapper db;

  @Test
  void batchPreservesInputOrderAndDeduplicatesRequests() {
    String session = publishedSession();
    var first = new BookingIntent("batch-z", "first");
    var later = new BookingIntent("batch-a", "later");
    var firstContext = context("1", "a");
    var laterContext = context("2", "b");
    var results = booking.submitBatch(session, List.of(first, later, first),
        List.of(firstContext, laterContext, firstContext));
    assertThat(results).extracting(Booking::userId).containsExactly("batch-z", "batch-a", "batch-z");
    assertThat(results.get(0).id()).isEqualTo(results.get(2).id());
    assertThat(results.get(0).seq()).isLessThan(results.get(1).seq());
    assertThat(db.dispatchable(booking.now()).stream()
        .filter(row -> row.aggregateId().equals(results.get(0).id()) || row.aggregateId().equals(results.get(1).id())))
        .extracting(Outbox::traceParent)
        .containsExactlyInAnyOrder("00-" + "1".repeat(32) + "-" + "a".repeat(16) + "-01",
            "00-" + "2".repeat(32) + "-" + "b".repeat(16) + "-01");
    booking.allocate(session);
    assertThat(db.currentRequest(results.get(0).id()).status()).isEqualTo("HELD");
    assertThat(db.currentRequest(results.get(1).id()).status()).isEqualTo("WAITING");
  }

  @Test
  void conflictingKeyRollsBackTheOtherUncommittedReservation() {
    String original = publishedSession();
    String target = publishedSession();
    booking.submit("batch-z", original, "conflict");
    var valid = new BookingIntent("batch-a", "valid");
    assertThatThrownBy(() -> booking.submitBatch(target, List.of(valid, new BookingIntent("batch-z", "conflict")),
        Collections.nCopies(2, Context.root())))
        .isInstanceOf(DomainException.class);
    assertThat(booking.submit("batch-a", original, "valid").sessionId()).isEqualTo(original);
    assertThat(db.pending(target)).isEmpty();
  }

  private String publishedSession() {
    var activity = booking.createActivity("organizer", "Batch audit", "");
    var session = booking.createSession("organizer", activity.id(), "Batch audit", 1, 0, 60);
    return booking.publish("organizer", session.id()).id();
  }

  private Context context(String trace, String span) {
    var spanContext = SpanContext.create(trace.repeat(32), span.repeat(16), TraceFlags.getSampled(),
        TraceState.getDefault());
    return Context.root().with(Span.wrap(spanContext));
  }
}
