package cn.hm.event;

import cn.hm.event.domain.*;
import cn.hm.event.domain.Rows.*;
import cn.hm.event.messaging.EventConsumer;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

@EnabledIfEnvironmentVariable(named="EVENT_MQ_IT",matches="true")
@ActiveProfiles({"test","mysql-it"})
@SpringBootTest(properties={"app.messaging=rocketmq","app.jobs-enabled=false","app.mq-topic=event_it_v1","app.mq-consumer-group=event-integration-v1",
    "spring.datasource.url=jdbc:mysql://127.0.0.1:13406/eventfulfill_mq_it?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true"})
class RocketMqIntegrationTest {
    private Booking submitAndAwait(String user, String session, String state) {
        Booking request = booking.submit(user, session, UUID.randomUUID().toString());
        await().atMost(Duration.ofSeconds(35)).until(() -> state.equals(db.request(request.id()).status()));
        return db.request(request.id());
    }

    @Test void mixedPaymentCancellationAndArrivalPreserveFifo() throws Exception {
        var activity = booking.createActivity("owner", "mixed", "");
        var pool = Executors.newFixedThreadPool(8);
        try {
            for (int round = 0; round < 5; round++) {
                var session = booking.createSession("owner", activity.id(), "mixed-" + round, 2, 500, 300).id();
                booking.publish("owner", session);
                var paid = submitAndAwait("payer", session, "HELD");
                var released = submitAndAwait("cancel", session, "HELD");
                var first = submitAndAwait("first", session, "WAITING");
                var second = submitAndAwait("second", session, "WAITING");
                var gate = new CyclicBarrier(8);
                List<Callable<Object>> calls = new ArrayList<>();
                for (int i = 0; i < 2; i++) calls.add(() -> {
                    gate.await(10, TimeUnit.SECONDS);
                    return booking.payment("pay-" + paid.id(), paid.orderId(), 500);
                });
                calls.add(() -> {
                    gate.await(10, TimeUnit.SECONDS);
                    return booking.cancelOrder("cancel", released.orderId());
                });
                for (int i = 0; i < 5; i++) {
                    String user = "new-" + i;
                    calls.add(() -> {
                        gate.await(10, TimeUnit.SECONDS);
                        return submitAndAwait(user, session, "WAITING");
                    });
                }
                for (var result : pool.invokeAll(calls, 50, TimeUnit.SECONDS)) result.get();
                assertThat(db.request(first.id()).status()).isEqualTo("HELD");
                assertThat(db.request(second.id()).status()).isEqualTo("WAITING");
                assertThat(booking.ticket("payer", paid.orderId())).isNotNull();
                assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM admission_ticket WHERE order_id=?", Integer.class, paid.orderId())).isOne();
                assertThat(db.session(session).used()).isEqualTo(2);
                assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM allocation WHERE session_id=? AND status IN ('HELD','CONFIRMED')", Integer.class, session)).isEqualTo(2);
            }
        } finally { pool.shutdownNow(); }
    }
    @Autowired BookingService booking;@Autowired EventMapper db;@Autowired JdbcTemplate jdbc;@Autowired ObjectMapper json;
    @Test void durableAcceptanceTraversesRealBrokerWithIdempotentConsumer() throws Exception {
        Activity a=booking.createActivity("owner","mq-roundtrip","");Session s=booking.createSession("owner",a.id(),"mq",1,0,60);booking.publish("owner",s.id());
        Booking b=booking.submit("mq-user",s.id(),UUID.randomUUID().toString());assertThat(b.status()).isEqualTo("ACCEPTED");
        // No scanner or direct allocate call in this test. Allocation can only arrive through the real broker.
        await().atMost(Duration.ofSeconds(35)).untilAsserted(()->assertThat(db.request(b.id()).status()).isEqualTo("HELD"));
        String event=jdbc.queryForObject("SELECT id FROM outbox_event WHERE aggregate_id=? AND topic='BOOKING_ACCEPTED'",String.class,b.id());
        await().atMost(Duration.ofSeconds(10)).untilAsserted(()->assertThat(db.received("rocketmq",event)).isEqualTo(1));
        DefaultMQProducer producer=new DefaultMQProducer("event-integration-duplicate-"+UUID.randomUUID());producer.setNamesrvAddr("127.0.0.1:19876");producer.start();
        try {
            byte[] bytes=json.writeValueAsBytes(Map.of("id",event,"topic","BOOKING_ACCEPTED","aggregate",b.id(),"payload",s.id()));
            producer.send(new Message("event_it_v1","BOOKING_ACCEPTED",event,bytes));
            producer.send(new Message("event_it_v1","BOOKING_ACCEPTED",event,bytes));
            Thread.sleep(1500);
            assertThat(db.session(s.id()).used()).isEqualTo(1);assertThat(db.received("rocketmq",event)).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM booking_order WHERE request_id=?",Integer.class,b.id())).isEqualTo(1);
        } finally {producer.shutdown();}
    }
    @Test void leaseTokenPreventsOldPublisherOverwritingNewLease() {
        String id=UUID.randomUUID().toString();var now=booking.now();db.outbox(id,"TEST_LEASE",id,"test",now);
        assertThat(db.leaseEvent(id,"old",now,now.plusSeconds(1))).isEqualTo(1);
        assertThat(db.leaseEvent(id,"new",now.plusSeconds(2),now.plusSeconds(30))).isEqualTo(1);
        assertThat(db.sent(id,"old")).isZero();assertThat(db.sent(id,"new")).isEqualTo(1);
    }
}
