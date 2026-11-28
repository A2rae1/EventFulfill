package cn.hm.event;

import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.assertj.core.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="EVENT_R14_REAL",matches="true")
@ActiveProfiles("test")
@Import(BookingIntegrationTest.Config.class)
@SpringBootTest(properties={
    "spring.datasource.url=jdbc:mysql://127.0.0.1:13406/eventfulfill_r14_race?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true",
    "spring.datasource.username=eventfulfill","spring.datasource.password=${EVENT_DB_PASSWORD}",
    "spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver"})
class DeadlineRaceMySqlTest extends BookingIntegrationTest {
  @Autowired PlatformTransactionManager transactions;

  private void together(Runnable... actions) throws Exception {
    var pool=Executors.newFixedThreadPool(actions.length);var barrier=new CyclicBarrier(actions.length);
    try {
      var jobs=new ArrayList<Future<?>>();
      for(var action:actions)jobs.add(pool.submit(()->{barrier.await(10,TimeUnit.SECONDS);action.run();return null;}));
      for(var job:jobs)job.get(20,TimeUnit.SECONDS);
    }finally{pool.shutdownNow();assertThat(pool.awaitTermination(5,TimeUnit.SECONDS)).isTrue();}
  }

  @Test void paymentAndDuplicateExpiryBeforeDeadlineNeverReleaseConfirmedCapacity() throws Exception {
    for(int i=0;i<8;i++) {
      var s=session(1,200,60);var owner=book(s,"paid-"+s.id());var waiter=book(s,"waiting-"+s.id());
      String event="payment-"+owner.id();
      together(()->service.payment(event,owner.orderId(),200),()->service.expire(owner.orderId()),()->service.expire(owner.orderId()));
      assertThat(db.order(owner.orderId()).status()).isEqualTo("CONFIRMED");
      assertThat(db.request(waiter.id()).status()).isEqualTo("WAITING");
      assertThat(db.session(s.id()).used()).isEqualTo(1);invariant(s.id());
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM admission_ticket WHERE order_id=?",Integer.class,owner.orderId())).isEqualTo(1);
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE aggregate_id=? AND topic='MOCK_REFUND_REQUESTED'",Integer.class,owner.orderId())).isZero();
    }
  }

  @Test void paymentAtDeadlineRefundsOnceAndPromotesOnlyFirstWaiter() throws Exception {
    for(int i=0;i<8;i++) {
      var s=session(1,200,60);var owner=book(s,"late-"+s.id());var first=book(s,"first-"+s.id());var second=book(s,"second-"+s.id());
      clock.advance(60);String event="payment-"+owner.id();
      together(()->service.payment(event,owner.orderId(),200),()->service.expire(owner.orderId()),()->service.expire(owner.orderId()),()->service.allocate(s.id()));
      service.payment(event,owner.orderId(),200);service.expire(owner.orderId());
      assertThat(db.order(owner.orderId()).status()).isEqualTo("EXPIRED");
      assertThat(db.request(first.id()).status()).isEqualTo("HELD");
      assertThat(db.order(db.request(first.id()).orderId()).kind()).isEqualTo("WAITLIST_OFFER");
      assertThat(db.request(second.id()).status()).isEqualTo("WAITING");invariant(s.id());
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM allocation WHERE order_id=? AND status='RELEASED'",Integer.class,owner.orderId())).isEqualTo(1);
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM admission_ticket WHERE order_id=?",Integer.class,owner.orderId())).isZero();
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM payment_event WHERE event_id=?",Integer.class,event)).isEqualTo(1);
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE aggregate_id=? AND topic='MOCK_REFUND_REQUESTED'",Integer.class,owner.orderId())).isEqualTo(1);
      assertThatThrownBy(()->service.payment(event,owner.orderId(),201)).isInstanceOf(cn.hm.event.domain.DomainException.class);
    }
  }

  @Test void paymentWaitingForSessionLockRechecksDeadlineAfterLockRelease() throws Exception {
    var s=session(1,200,60);var owner=book(s,"blocked-"+s.id());var waiter=book(s,"fifo-"+s.id());
    var pool=Executors.newFixedThreadPool(2);var begun=new CountDownLatch(2);var jobs=new ArrayList<Future<?>>();
    try {
      new TransactionTemplate(transactions).executeWithoutResult(tx->{
        db.lockSession(s.id());
        jobs.add(pool.submit(()->{begun.countDown();service.payment("payment-"+owner.id(),owner.orderId(),200);}));
        jobs.add(pool.submit(()->{begun.countDown();service.expire(owner.orderId());}));
        try{assertThat(begun.await(5,TimeUnit.SECONDS)).isTrue();}catch(InterruptedException e){Thread.currentThread().interrupt();throw new AssertionError(e);}
        assertThat(jobs).allMatch(job->!job.isDone());clock.advance(60);
      });
      for(var job:jobs)job.get(20,TimeUnit.SECONDS);
      assertThat(db.order(owner.orderId()).status()).isEqualTo("EXPIRED");
      assertThat(db.request(waiter.id()).status()).isEqualTo("HELD");invariant(s.id());
    } finally {pool.shutdownNow();assertThat(pool.awaitTermination(5,TimeUnit.SECONDS)).isTrue();}
  }
}
