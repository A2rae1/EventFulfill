package cn.hm.event.domain;

import cn.hm.event.domain.BookingService.BookingIntent;
import cn.hm.event.domain.Rows.Booking;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.context.Context;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Per-session submission batches share one commit. Responses wait for that commit. */
@Component
public class BookingIntake {
  private static final int QUEUE_CAPACITY = 128;
  private static final long GATHER_NANOS = TimeUnit.MILLISECONDS.toNanos(3);
  private final BookingService service;
  private final int batchSize;
  private final ExecutorService workers;
  private final DistributionSummary groupSizes;
  private final MeterRegistry metrics;
  private final List<ArrayBlockingQueue<Call>> queues;

  private record Call(String sessionId, BookingIntent intent, Context context,
                      CompletableFuture<Booking> result) {}

  public BookingIntake(BookingService service, MeterRegistry metrics,
                       @Value("${app.booking-intake-batch-size:1}") int batchSize,
                       @Value("${app.booking-intake-stripes:4}") int configuredStripes) {
    this.service = service;
    this.metrics = metrics;
    this.groupSizes = metrics.summary("event.booking.intake.group.size");
    this.batchSize = Math.max(1, Math.min(32, batchSize));
    if (this.batchSize == 1) {
      queues = List.of();
      workers = null;
      return;
    }
    int stripes = Math.max(1, Math.min(16, configuredStripes));
    queues = new ArrayList<>(stripes);
    workers = Executors.newFixedThreadPool(stripes);
    for (int index = 0; index < stripes; index++) {
      var queue = new ArrayBlockingQueue<Call>(QUEUE_CAPACITY);
      queues.add(queue);
      workers.execute(() -> run(queue));
    }
  }

  public Booking submit(String user, String sessionId, String key) {
    if (workers == null) return service.submit(user, sessionId, key);
    var queue = queues.get(Math.floorMod(sessionId.hashCode(), queues.size()));
    var call = new Call(sessionId, new BookingIntent(user, key), Context.current(), new CompletableFuture<>());
    if (workers.isShutdown()) throw busy();
    if (!queue.offer(call)) {
      // Batching is optional. A saturated stripe can still use the existing durable path
      // under the same HTTP admission permit.
      metrics.counter("event.booking.intake.bypassed", "reason", "queue_full").increment();
      return service.submit(user, sessionId, key);
    }
    if (workers.isShutdown() && queue.remove(call)) throw busy();
    try {
      return call.result().get();
    } catch (InterruptedException interrupted) {
      queue.remove(call);
      Thread.currentThread().interrupt();
      throw new DomainException(503, "INTERRUPTED", "请求已中断，请使用原幂等键重试");
    } catch (ExecutionException failed) {
      if (failed.getCause() instanceof RuntimeException cause) throw cause;
      throw new IllegalStateException(failed.getCause());
    }
  }

  private void run(ArrayBlockingQueue<Call> queue) {
    while (!Thread.currentThread().isInterrupted()) {
      var calls = new ArrayList<Call>(batchSize);
      try {
        calls.add(queue.take());
        long end = System.nanoTime() + GATHER_NANOS;
        while (calls.size() < batchSize) {
          var next = queue.poll(Math.max(0L, end - System.nanoTime()), TimeUnit.NANOSECONDS);
          if (next == null) break;
          calls.add(next);
        }
      } catch (InterruptedException stopped) {
        calls.forEach(call -> call.result().completeExceptionally(busy()));
        Thread.currentThread().interrupt();
        break;
      }
      var bySession = new LinkedHashMap<String, List<Call>>();
      for (var call : calls) bySession.computeIfAbsent(call.sessionId(), ignored -> new ArrayList<>()).add(call);
      bySession.values().forEach(this::process);
    }
  }

  private void process(List<Call> calls) {
    groupSizes.record(calls.size());
    if (calls.size() == 1) {
      submitOne(calls.get(0));
      return;
    }
    try {
      var bookings = service.submitBatch(calls.get(0).sessionId(),
          calls.stream().map(Call::intent).toList(), calls.stream().map(Call::context).toList());
      for (int index = 0; index < calls.size(); index++)
        calls.get(index).result().complete(bookings.get(index));
    } catch (DomainException invalidMember) {
      // The batch rolled back. Isolate invalid members using the existing request path.
      metrics.counter("event.booking.intake.fallback").increment();
      calls.forEach(this::submitOne);
    } catch (RuntimeException failed) {
      calls.forEach(call -> call.result().completeExceptionally(failed));
    }
  }

  private void submitOne(Call call) {
    try (var ignored = call.context().makeCurrent()) {
      call.result().complete(service.submit(call.intent().user(), call.sessionId(), call.intent().key()));
    } catch (RuntimeException failed) {
      call.result().completeExceptionally(failed);
    }
  }

  private static DomainException busy() {
    return new DomainException(503, "ADMISSION_BUSY", "预约请求较多，请稍后重试");
  }

  @PreDestroy
  void close() {
    if (workers == null) return;
    workers.shutdownNow();
    for (var queue : queues) {
      var abandoned = new ArrayList<Call>();
      queue.drainTo(abandoned);
      abandoned.forEach(call -> call.result().completeExceptionally(busy()));
    }
  }
}
