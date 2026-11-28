package cn.hm.event;

import cn.hm.event.domain.*;
import cn.hm.event.domain.Rows.*;
import cn.hm.event.messaging.LocalDispatcher;
import cn.hm.event.persistence.EventMapper;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import static org.assertj.core.api.Assertions.*;

@SpringBootTest(properties="spring.datasource.url=jdbc:h2:mem:local_deadline;MODE=MySQL;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=15000;DATABASE_TO_LOWER=TRUE")
@ActiveProfiles("test")
@Import(BookingIntegrationTest.Config.class)
class LocalDeadlineIntegrationTest {
    @Autowired BookingService service; @Autowired EventMapper db; @Autowired JdbcTemplate jdbc;
    @Autowired BookingIntegrationTest.MutableClock clock;
    Session session(int capacity,int price,int ttl) {
        var a=service.createActivity("owner","deadline","");
        return service.publish("owner",service.createSession("owner",a.id(),"deadline",capacity,price,ttl).id());
    }
    Booking book(Session s,String user) {
        var b=service.submit(user,s.id(),UUID.randomUUID().toString());service.allocate(s.id());return db.request(b.id());
    }
    void invariant(String id) {
        assertThat(db.session(id).used()).isEqualTo(jdbc.queryForObject("SELECT COUNT(*) FROM allocation WHERE session_id=? AND status IN ('HELD','CONFIRMED')",Integer.class,id));
    }
    @Autowired org.springframework.transaction.PlatformTransactionManager transactionManager;
    @Test void localDeadlineDefersWithoutRetryThenExpiresAndPromotesWaiter() {
        var s=session(1,100,4);var first=book(s,"local-first"+s.id());var next=book(s,"local-next"+s.id());
        String event=jdbc.queryForObject("SELECT id FROM outbox_event WHERE aggregate_id=? AND topic='ORDER_DEADLINE'",String.class,first.orderId());
        var dispatcher=new LocalDispatcher(db,service,new org.springframework.transaction.support.TransactionTemplate(transactionManager));
        org.springframework.test.util.ReflectionTestUtils.setField(dispatcher,"messaging","local");
        dispatcher.tick();assertThat(db.order(first.orderId()).status()).isEqualTo("HELD");
        assertThat(db.received("local",event)).isZero();
        assertThat(jdbc.queryForObject("SELECT attempts FROM outbox_event WHERE id=?",Integer.class,event)).isZero();
        jdbc.update("UPDATE outbox_event SET status='SENDING',lease_token='old',lease_until=? WHERE id=?",service.now().minusSeconds(1),event);
        dispatcher.tick();
        assertThat(jdbc.queryForObject("SELECT status FROM outbox_event WHERE id=?",String.class,event)).isEqualTo("PENDING");
        assertThat(db.received("local",event)).isZero();
        jdbc.update("UPDATE outbox_event SET status='SENDING',lease_token='active',lease_until=? WHERE id=?",service.now().plusSeconds(2),event);
        assertThat(db.deferLocalDeadline(event,service.now().plusSeconds(4),service.now())).isZero();
        clock.advance(5);dispatcher.tick();dispatcher.tick();
        assertThat(db.order(first.orderId()).status()).isEqualTo("EXPIRED");assertThat(db.request(next.id()).status()).isEqualTo("HELD");
        assertThat(db.received("local",event)).isEqualTo(1);invariant(s.id());
    }

}
