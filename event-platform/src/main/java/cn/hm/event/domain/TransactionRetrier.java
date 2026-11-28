package cn.hm.event.domain;

import io.micrometer.core.instrument.MeterRegistry;
import java.sql.SQLException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Retry a fresh transaction, never statements inside an already failed transaction. */
@Component
public class TransactionRetrier {
  private final TransactionTemplate transactions;
  private final MeterRegistry metrics;

  public TransactionRetrier(TransactionTemplate transactions, MeterRegistry metrics) {
    this.transactions = transactions;
    this.metrics = metrics;
  }

  public <T> T execute(Supplier<T> work) {
    // An outer transaction owns its snapshot and rollback contract; its caller must retry it.
    if (TransactionSynchronizationManager.isActualTransactionActive()) return work.get();
    for (int attempt = 0; ; attempt++) {
      try {
        return transactions.execute(status -> work.get());
      } catch (RuntimeException failure) {
        if (!deadlock(failure) || attempt >= 5) throw failure;
        metrics.counter("event.booking.transaction.retries", "cause", "deadlock").increment();
        try {
          Thread.sleep(ThreadLocalRandom.current().nextLong(5L << attempt, 10L << attempt));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new DomainException(503, "INTERRUPTED", "请求已中断，请使用原幂等键重试");
        }
      }
    }
  }

  private boolean deadlock(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause())
      if (cause instanceof SQLException sql && sql.getErrorCode() == 1213
          && "40001".equals(sql.getSQLState())) return true;
    return false;
  }
}
