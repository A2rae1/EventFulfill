package cn.hm.event;

import cn.hm.event.domain.BookingService;
import cn.hm.event.persistence.EventMapper;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import static org.assertj.core.api.Assertions.*;

@SpringBootTest(properties={"spring.datasource.url=jdbc:h2:mem:outbox_lease;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=15000","app.messaging=local","app.jobs-enabled=false"})
@ActiveProfiles("test")
class OutboxLeaseIntegrationTest {
  @Autowired EventMapper db;
  @Autowired org.springframework.jdbc.core.JdbcTemplate jdbc;
  final List<String> fixtures=new ArrayList<>();
  final LocalDateTime now=LocalDateTime.of(2026,11,20,0,0);

  List<String> events(int count) {
    var ids=new ArrayList<String>();
    for(int i=0;i<count;i++) {String id=UUID.randomUUID().toString();ids.add(id);db.outbox(id,"ORDER_HELD",id,"lease-test",now);}
    fixtures.addAll(ids);return ids;
  }

  @org.junit.jupiter.api.AfterEach void removeOnlyThisTestsLeaseRows() {
    for(String id:fixtures)jdbc.update("DELETE FROM outbox_event WHERE id=?",id);
  }

  @Test void concurrentPublishersCannotBothOwnTheSameBatch() throws Exception {
    var ids=events(32);var ready=new CountDownLatch(2);var start=new CountDownLatch(1);
    var pool=Executors.newFixedThreadPool(2);
    try {
      var tasks=new ArrayList<Future<List<String>>>();
      for(int i=0;i<2;i++)tasks.add(pool.submit(()->{
        String token=BookingService.id();ready.countDown();start.await();
        db.leaseEvents(ids,token,now,now.plusSeconds(30));return db.leasedIds(ids,token);
      }));
      assertThat(ready.await(5,TimeUnit.SECONDS)).isTrue();start.countDown();
      var a=tasks.get(0).get(10,TimeUnit.SECONDS);var b=tasks.get(1).get(10,TimeUnit.SECONDS);
      var intersection=new HashSet<>(a);intersection.retainAll(b);assertThat(intersection).isEmpty();
      var union=new HashSet<>(a);union.addAll(b);assertThat(union).containsExactlyInAnyOrderElementsOf(ids);
    } finally {start.countDown();pool.shutdownNow();}
  }

  @Test void staleOwnerCannotAcknowledgeRenewedLeaseOrFutureEvent() {
    var ids=events(3);String old=BookingService.id(),fresh=BookingService.id();
    assertThat(db.leaseEvents(ids.subList(0,2),old,now,now.plusSeconds(30))).isEqualTo(2);
    assertThat(db.leaseEvents(ids.subList(0,2),fresh,now,now.plusSeconds(30))).isZero();
    assertThat(db.sentEvents(List.of(ids.get(0)),old)).isEqualTo(1);
    assertThat(db.leaseEvents(ids.subList(0,2),fresh,now.plusSeconds(31),now.plusSeconds(61))).isEqualTo(1);
    assertThat(db.sentEvents(ids,old)).isZero();
    assertThat(db.leasedIds(ids,old)).isEmpty();
    assertThat(db.sentEvents(ids,fresh)).isEqualTo(1);
    assertThat(db.sentEvents(ids,fresh)).isZero();
    // The third candidate was never leased, so neither publisher may mark it sent.
    assertThat(jdbc.queryForObject("SELECT status FROM outbox_event WHERE id=?",String.class,ids.get(2))).isEqualTo("PENDING");
    for(String id:ids.subList(0,2))assertThat(jdbc.queryForObject("SELECT status FROM outbox_event WHERE id=?",String.class,id)).isEqualTo("SENT");
  }
}
