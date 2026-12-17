package cn.hm.event;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import cn.hm.event.domain.*;
import cn.hm.event.messaging.EventConsumer;
import cn.hm.event.persistence.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;

/** Diagnostic tests of current bottlenecks; timings are not MySQL capacity measurements. */
@SpringBootTest(properties="spring.datasource.url=jdbc:h2:mem:event_optimization_audit;MODE=MySQL;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=15000;DATABASE_TO_LOWER=TRUE")
@ActiveProfiles("test")
class OptimizationAuditTest {
  @Autowired BookingService booking;
  @Autowired EventMapper db;
  @Autowired EventConsumer consumer;
  @Autowired JdbcTemplate jdbc;
  @Autowired TransactionTemplate tx;
  @Autowired TransactionRetrier retrier;
  @Autowired org.springframework.scheduling.TaskScheduler scheduler;
  @Autowired @org.springframework.beans.factory.annotation.Qualifier("outboxScheduler")
  org.springframework.scheduling.TaskScheduler publisherScheduler;

  private Rows.Session session() {
    var a=booking.createActivity("audit-owner","audit","");
    var s=booking.createSession("audit-owner",a.id(),"audit",7,0,600);
    return booking.publish("audit-owner",s.id());
  }

  @Test void coalescedReceiptsRollBackAllocationOnWriteFailureAndThenReplay() {
    var s = session();
    var request = booking.submit("batch-replay-user", s.id(), UUID.randomUUID().toString());
    var existing = UUID.randomUUID().toString();
    var pending = UUID.randomUUID().toString();
    db.receipt("rocketmq", existing, booking.now());

    assertThatThrownBy(() -> consumer.consumeBookings(s.id(), List.of(existing, pending, "x".repeat(37))))
        .isInstanceOf(org.springframework.dao.DataAccessException.class);
    assertThat(db.pending(s.id())).extracting(Rows.Booking::id).containsExactly(request.id());
    assertThat(db.session(s.id()).used()).isZero();
    assertThat(db.received("rocketmq", pending)).isZero();

    consumer.consumeBookings(s.id(), List.of(existing, pending, pending));
    consumer.consumeBookings(s.id(), List.of(existing, pending));
    assertThat(db.pending(s.id())).isEmpty();
    assertThat(db.session(s.id()).used()).isEqualTo(1);
    assertThat(db.received("rocketmq", existing)).isEqualTo(1);
    assertThat(db.received("rocketmq", pending)).isEqualTo(1);
  }

  @Test void allocationHasBoundedTransactionsAndEventuallyDrainsBacklog() {
    var s=session();
    for(int i=0;i<240;i++) booking.submit("audit-"+i,s.id(),UUID.randomUUID().toString());
    long started=System.nanoTime(); booking.allocate(s.id());
    long elapsed=TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started);
    assertThat(db.pending(s.id())).hasSize(208);
    assertThat(db.session(s.id()).used()).isEqualTo(7);
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM waitlist_entry WHERE session_id=? AND status='WAITING'",Integer.class,s.id())).isEqualTo(25);
    for(int i=0;i<7;i++)booking.allocate(s.id());
    assertThat(db.pending(s.id())).isEmpty();
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM waitlist_entry WHERE session_id=? AND status='WAITING'",Integer.class,s.id())).isEqualTo(233);
    System.out.println("FIX E-BATCH first transaction=32 requests; first_batch_ms="+elapsed+"; final held=7 waiting=233");
  }

  @Test void fullSessionInspectsBacklogOnceWithoutProbingWaitlistForEveryRequest() {
    var s=session();
    for(int i=0;i<7;i++) booking.submit("fill-"+i,s.id(),UUID.randomUUID().toString());
    booking.allocate(s.id());
    for(int i=0;i<33;i++) booking.submit("queue-"+i,s.id(),UUID.randomUUID().toString());

    var calls=new HashMap<String,Integer>();
    var counting=(EventMapper)java.lang.reflect.Proxy.newProxyInstance(
        getClass().getClassLoader(),new Class<?>[]{EventMapper.class},(proxy,method,args)->{
          calls.merge(method.getName(),1,Integer::sum);
          try{return method.invoke(db,args);}
          catch(java.lang.reflect.InvocationTargetException error){throw error.getCause();}
        });
    var measured=new BookingService(counting,java.time.Clock.systemUTC(),retrier);
    tx.executeWithoutResult(status->measured.allocate(s.id()));

    System.out.println("R2 ALLOCATION pendingBatch="+calls.getOrDefault("pendingBatch",0)
        +" firstWait="+calls.getOrDefault("firstWait",0)+" take="+calls.getOrDefault("take",0)
        +" lockSession="+calls.getOrDefault("lockSession",0));
    assertThat(db.session(s.id()).used()).isEqualTo(7);
    assertThat(db.pending(s.id())).extracting(Rows.Booking::userId).containsExactly("queue-32");
    var waiters=db.waitlist(s.id());
    assertThat(waiters).extracting(Rows.WaitEntry::userId).containsExactlyElementsOf(
        java.util.stream.IntStream.range(0,32).mapToObj(i->"queue-"+i).toList());
    assertThat(calls.getOrDefault("pendingBatch",0)).isEqualTo(1);
    assertThat(calls.getOrDefault("firstWait",0)).isZero();
    assertThat(calls.getOrDefault("take",0)).isZero();
    assertThat(calls.getOrDefault("insertWaitBatch",0)).isEqualTo(1);
    assertThat(calls.getOrDefault("markWaitBatch",0)).isEqualTo(1);
    assertThat(calls.getOrDefault("enqueueWaitBatch",0)).isEqualTo(1);
    assertThat(jdbc.queryForObject(
        "SELECT COUNT(*) FROM outbox_event e JOIN waitlist_entry w ON e.aggregate_id=w.request_id"
        + " WHERE e.topic='WAITLIST_JOINED' AND w.session_id=? AND e.payload=w.user_id",
        Integer.class,s.id())).isEqualTo(32);
  }

  @Test void incompleteOutboxWriteRollsBackWaitlistAndRequestState() {
    var s=session();
    for(int i=0;i<7;i++) booking.submit("rollback-fill-"+i,s.id(),UUID.randomUUID().toString());
    booking.allocate(s.id());
    for(int i=0;i<3;i++) booking.submit("rollback-wait-"+i,s.id(),UUID.randomUUID().toString());
    var fault=mock(EventMapper.class,org.mockito.AdditionalAnswers.delegatesTo(db));
    doReturn(0).when(fault).enqueueWaitBatch(anyList(),any(),nullable(String.class));
    var measured=new BookingService(fault,java.time.Clock.systemUTC(),retrier);
    assertThatThrownBy(()->tx.executeWithoutResult(status->measured.allocate(s.id())))
        .isInstanceOf(IllegalStateException.class).hasMessage("Incomplete waitlist batch");
    assertThat(db.pending(s.id())).hasSize(3);
    assertThat(db.waitlist(s.id())).isEmpty();
    assertThat(db.session(s.id()).used()).isEqualTo(7);
  }

  @Test void lockedHotSessionBlocksAcceptanceButOtherSessionContinues() throws Exception {
    var hot=session(); var other=session();
    var replayKey=UUID.randomUUID().toString();
    var original=booking.submit("audit-replay",hot.id(),replayKey);
    var locked=new CountDownLatch(1); var release=new CountDownLatch(1); var caller=new CountDownLatch(1);
    var pool=Executors.newFixedThreadPool(3);
    try {
      var holder=pool.submit(()->tx.executeWithoutResult(t->{db.lockSession(hot.id());locked.countDown();try{release.await(5,TimeUnit.SECONDS);}catch(InterruptedException e){Thread.currentThread().interrupt();throw new RuntimeException(e);}}));
      assertThat(locked.await(3,TimeUnit.SECONDS)).isTrue();
      var waiting=pool.submit(()->{caller.countDown();return booking.submit("audit-hot",hot.id(),UUID.randomUUID().toString());});
      assertThat(caller.await(1,TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(()->waiting.get(200,TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
      assertThat(pool.submit(()->booking.submit("audit-replay",hot.id(),replayKey)).get(2,TimeUnit.SECONDS).id())
          .isEqualTo(original.id());
      assertThat(pool.submit(()->booking.submit("audit-other",other.id(),UUID.randomUUID().toString())).get(2,TimeUnit.SECONDS).status()).isEqualTo("ACCEPTED");
      release.countDown(); holder.get(2,TimeUnit.SECONDS); assertThat(waiting.get(2,TimeUnit.SECONDS).status()).isEqualTo("ACCEPTED");
      System.out.println("AUDIT E-LOCK hot acceptance blocked >200ms by injected row lock; other session accepted");
    } finally {release.countDown();pool.shutdownNow();}
  }

  @Test void exactPaymentReplayReturnsWhileTheSessionIsLocked() throws Exception {
    var activity = booking.createActivity("audit-owner", "payment replay", "");
    var session = booking.createSession("audit-owner", activity.id(), "payment replay", 1, 500, 600);
    booking.publish("audit-owner", session.id());
    var request = booking.submit("audit-payment", session.id(), UUID.randomUUID().toString());
    booking.allocate(session.id());
    String order = db.currentRequest(request.id()).orderId();
    String event = UUID.randomUUID().toString();
    var paid = booking.payment(event, order, 500);
    var locked = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var workers = Executors.newFixedThreadPool(2);
    try {
      var holder = workers.submit(() -> tx.executeWithoutResult(status -> {
        db.lockSession(session.id());
        locked.countDown();
        try {
          if (!release.await(8, TimeUnit.SECONDS)) throw new AssertionError("Session lock not released");
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new AssertionError(interrupted);
        }
      }));
      assertThat(locked.await(3, TimeUnit.SECONDS)).isTrue();
      assertThat(workers.submit(() -> booking.payment(event, order, 500)).get(2, TimeUnit.SECONDS))
          .isEqualTo(paid);
      release.countDown();
      holder.get(2, TimeUnit.SECONDS);
      assertThatThrownBy(() -> booking.payment(event, order, 501)).isInstanceOf(DomainException.class);
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  @Test void futureTimeoutDoesNotCancelUnderlyingSummaryWork() throws Exception {
    var events=mock(EventMapper.class); var stats=mock(SessionSummaryMapper.class);
    var s=session();
    when(events.sessionScopes(List.of(s.id())))
        .thenReturn(List.of(new EventMapper.SessionScope(s.id(), s.ownerId())));
    var started=new CountDownLatch(1); var release=new CountDownLatch(1);
    when(stats.summary(s.id())).thenAnswer(invocation->{started.countDown();release.await(6,TimeUnit.SECONDS);return null;});
    var pool=AsyncWork.pool(1,1,1);pool.initialize();
    try {
      var summaries=new BatchSummaries(events,stats,pool);
      var result=summaries.load(s.ownerId(),List.of(s.id()));
      assertThat(started.getCount()).isZero(); assertThat(result.get(0).status()).isEqualTo("UNAVAILABLE");
      assertThat(pool.getActiveCount()).isEqualTo(1);
      System.out.println("AUDIT E-JUC response UNAVAILABLE after future timeout; underlying executor active=1 (controlled blocked mapper)");
    } finally {release.countDown();pool.shutdown();}
  }

  @Test void expiredQueuedSummariesDoNotStartNewDatabaseReads() throws Exception {
    var events = mock(EventMapper.class);
    var stats = mock(SessionSummaryMapper.class);
    var session = session();
    when(events.sessionScopes(List.of("queued-one", "queued-two"))).thenReturn(List.of(
        new EventMapper.SessionScope("queued-one", session.ownerId()),
        new EventMapper.SessionScope("queued-two", session.ownerId())));
    var executor = AsyncWork.pool(1, 1, 4);
    executor.initialize();
    var release = new CountDownLatch(1);
    executor.execute(() -> {
      try {
        release.await(8, TimeUnit.SECONDS);
      } catch (InterruptedException error) {
        Thread.currentThread().interrupt();
      }
    });
    try {
      var summaries = new BatchSummaries(events, stats, executor);
      var result = summaries.load(session.ownerId(), List.of("queued-one", "queued-two"));
      assertThat(result).extracting(BatchSummaries.Result::status)
          .containsExactly("UNAVAILABLE", "UNAVAILABLE");
      var drained = new CountDownLatch(1);
      executor.execute(drained::countDown);
      release.countDown();
      assertThat(drained.await(3, TimeUnit.SECONDS)).isTrue();
      verifyNoInteractions(stats);
    } finally {
      release.countDown();
      executor.shutdown();
    }
  }

  @Test void slowPublishDoesNotBlockReconciliationScheduler() throws Exception {
    var nativeScheduler=(org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler)scheduler;
    assertThat(nativeScheduler.getScheduledThreadPoolExecutor().getCorePoolSize()).isEqualTo(1);
    var entered=new CountDownLatch(1); var release=new CountDownLatch(1); var reconciled=new CountDownLatch(1);
    assertThat(publisherScheduler).isNotSameAs(scheduler);
    var publisher=publisherScheduler.schedule(()->{entered.countDown();try{release.await(3,TimeUnit.SECONDS);}catch(InterruptedException e){Thread.currentThread().interrupt();}},java.time.Instant.now());
    try {
      assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();
      scheduler.schedule(reconciled::countDown,java.time.Instant.now());
      assertThat(reconciled.await(1,TimeUnit.SECONDS)).isTrue();
      release.countDown(); publisher.get(2,TimeUnit.SECONDS);
      assertThat(reconciled.await(2,TimeUnit.SECONDS)).isTrue();
      System.out.println("FIX E-SCHEDULER reconciliation runs while publisher is blocked");
    } finally {release.countDown();}
  }

  @Test void cacheOutageCoalescesHotKeyReads() throws Exception {
    var redis=mock(org.springframework.data.redis.core.StringRedisTemplate.class);
    var values=mock(org.springframework.data.redis.core.ValueOperations.class);
    when(redis.opsForValue()).thenReturn(values);
    when(values.get(any())).thenThrow(new org.springframework.data.redis.RedisConnectionFailureException("controlled outage"));
    var source=mock(EventMapper.class);var s=session();when(source.session(s.id())).thenReturn(s);
    @SuppressWarnings("unchecked")
    org.springframework.beans.factory.ObjectProvider<org.redisson.api.RedissonClient> locks=mock(org.springframework.beans.factory.ObjectProvider.class);
    var catalog=new SessionCatalog(source,redis,new com.fasterxml.jackson.databind.ObjectMapper(),locks,true);
    var pool=Executors.newFixedThreadPool(8);
    try {
      List<Callable<Rows.Session>> reads=new ArrayList<>();
      for(int i=0;i<40;i++)reads.add(()->catalog.get(s.id()));
      for(var future:pool.invokeAll(reads))assertThat(future.get(2,TimeUnit.SECONDS).id()).isEqualTo(s.id());
      verify(source,times(1)).session(s.id());
      System.out.println("FIX E-CACHE controlled Redis outage: 40 reads -> 1 DB load");
    } finally {pool.shutdownNow();}
  }

  @Test void deadlockRetryStartsFreshTransactionAndRollsBackFirstAttempt() {
    String aggregate=UUID.randomUUID().toString();
    var attempts=new java.util.concurrent.atomic.AtomicInteger();
    String result=retrier.execute(()->{
      jdbc.update("INSERT INTO audit_event VALUES(?,?,?,?,?,?)",UUID.randomUUID().toString(),"retry-test","TEST",aggregate,"isolated",java.time.LocalDateTime.now());
      if(attempts.incrementAndGet()==1)throw new org.springframework.dao.DeadlockLoserDataAccessException("injected first attempt",new java.sql.SQLException("deadlock","40001",1213));
      return "committed";
    });
    assertThat(result).isEqualTo("committed");assertThat(attempts.get()).isEqualTo(2);
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM audit_event WHERE aggregate_id=?",Integer.class,aggregate)).isEqualTo(1);
  }
}
