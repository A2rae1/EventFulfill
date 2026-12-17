package cn.hm.event.security;

import cn.hm.event.domain.DomainException;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

@Component
public class AdmissionGate {
    private final StringRedisTemplate redis;
    private final boolean enabled;
    private final MeterRegistry metrics;
    private final Semaphore bookingChecks;
    private final Semaphore bookingRequests;
    private static final DefaultRedisScript<Long> BUCKET=new DefaultRedisScript<>("""
        local current=redis.call('INCR',KEYS[1])
        if current==1 then redis.call('PEXPIRE',KEYS[1],ARGV[2]) end
        if current>tonumber(ARGV[1]) then return 0 end
        return 1
        """,Long.class);
    public AdmissionGate(
        StringRedisTemplate redis, MeterRegistry metrics,
        @Value("${app.redis-enabled:true}") boolean enabled,
        @Value("${app.booking-redis-max-in-flight:0}") int maxChecks,
        @Value("${app.booking-max-in-flight:0}") int maxRequests) {
        this.redis = redis;
        this.metrics = metrics;
        this.enabled = enabled;
        this.bookingChecks = maxChecks > 0 ? new Semaphore(maxChecks) : null;
        this.bookingRequests = maxRequests > 0 ? new Semaphore(maxRequests) : null;
    }

    /** Leave room for reads, payments and cancellations when booking requests build up. */
    public <T> T withinBookingLimit(Supplier<T> work) {
        if (bookingRequests == null) return work.get();
        if (!bookingRequests.tryAcquire()) {
            metrics.counter("event.booking.rejected", "reason", "capacity").increment();
            throw busy();
        }
        try {
            return work.get();
        } finally {
            bookingRequests.release();
        }
    }

    public void check(String dimension,int limit,int windowMs) {
        if (!enabled) return;
        boolean booking = dimension.startsWith("booking:");
        String operation = booking ? "booking" : "login";
        Semaphore permits = booking ? bookingChecks : null;
        long started = System.nanoTime();
        if (permits != null && !permits.tryAcquire()) {
            observe(operation, "busy", started);
            throw busy();
        }
        String outcome = "redis_error";
        try {
            Long decision = redis.execute(
                BUCKET, List.of("admission:" + dimension), String.valueOf(limit), String.valueOf(windowMs));
            if (Long.valueOf(1).equals(decision)) {
                outcome = "allowed";
                return;
            }
            if (Long.valueOf(0).equals(decision)) {
                outcome = "rate_limited";
                throw new DomainException(429, "RATE_LIMITED", "请求过于频繁，请稍后重试");
            }
            outcome = "unexpected_reply";
            throw unavailable();
        } catch (QueryTimeoutException timeout) {
            outcome = "redis_timeout";
            throw unavailable();
        } catch (RedisConnectionFailureException failure) {
            outcome = "redis_connection";
            throw unavailable();
        } catch (DomainException problem) {
            throw problem;
        } catch (RuntimeException failure) {
            throw unavailable();
        } finally {
            if (permits != null) permits.release();
            observe(operation, outcome, started);
        }
    }

    private void observe(String operation, String outcome, long started) {
        metrics.timer("event.admission.check", "operation", operation, "outcome", outcome)
            .record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
    }

    private static DomainException unavailable() {
        return new DomainException(503, "ADMISSION_UNAVAILABLE", "准入服务暂不可用，请稍后重试");
    }

    private static DomainException busy() {
        return new DomainException(503, "ADMISSION_BUSY", "预约请求较多，请稍后重试");
    }
}
