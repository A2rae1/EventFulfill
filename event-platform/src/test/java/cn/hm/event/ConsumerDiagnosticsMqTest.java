package cn.hm.event;

import cn.hm.event.domain.BookingService;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import static org.assertj.core.api.Assertions.*;

/** Temporarily renames only the diagnostics table in the explicitly named test schema. */
@EnabledIfEnvironmentVariable(named="EVENT_R14_REAL",matches="true")
@ActiveProfiles("test")
@SpringBootTest(properties={"app.messaging=rocketmq","app.jobs-enabled=false","app.reconcile-enabled=false",
    "app.mq-topic=event_r14_diag_${event.audit.phase:default}","app.mq-consumer-group=event-r14-diag-${event.audit.phase:default}",
    "app.mq-retry-delay-level=1",
    "spring.datasource.url=jdbc:mysql://127.0.0.1:13406/eventfulfill_r14_diag?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true",
    "spring.datasource.username=eventfulfill","spring.datasource.password=${EVENT_DB_PASSWORD}",
    "spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver"})
class ConsumerDiagnosticsMqTest {
  @Autowired BookingService clock; @Autowired EventMapper db; @Autowired JdbcTemplate jdbc;
  @Autowired MeterRegistry metrics; @Autowired ObjectMapper json;

  private String emit() {
    String id=UUID.randomUUID().toString();db.outbox(id,"ORDER_HELD",id,"diagnostic-probe-"+id,clock.now());return id;
  }
  private double counter(String result){return metrics.counter("event.mq.deliveries","result",result).count();}

  @Test void realBusinessFailureStillRollsBackAndRetriesWhenDiagnosticsAlsoFail() throws Exception {
    assertThat(jdbc.queryForObject("SELECT DATABASE()",String.class)).isEqualTo("eventfulfill_r14_diag");
    for(String table:List.of("notification_r14_hold","consumer_failure_r14_hold"))
      assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?",Integer.class,table)).isZero();
    double warmOk=counter("ok");String warm=emit();org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(()->db.received("rocketmq",warm)==1&&counter("ok")>warmOk);
    double retry=counter("retry"),ok=counter("ok");String id=null;boolean renamed=false;
    var report=new LinkedHashMap<String,Object>();
    try {
      jdbc.execute("RENAME TABLE notification TO notification_r14_hold, consumer_failure TO consumer_failure_r14_hold");renamed=true;
      id=emit();final String event=id;
      org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(()->counter("retry")>retry);
      assertThat(db.received("rocketmq",event)).isZero();assertThat(counter("ok")-ok).isZero();
      report.put("business_receipts_before_restore",0);report.put("business_failure_retries",counter("retry")-retry);
    }finally{
      if(renamed)jdbc.execute("RENAME TABLE notification_r14_hold TO notification, consumer_failure_r14_hold TO consumer_failure");
    }
    final String event=id;
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(25)).until(()->db.received("rocketmq",event)==1&&counter("ok")>ok);
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM notification WHERE event_id=?",Integer.class,id)).isEqualTo(1);
    report.put("event",id);report.put("tables_restored",true);report.put("final_receipts",1);report.put("final_notifications",1);
    Path output=Path.of(System.getProperty("event.audit.output","target/r14-diagnostics.json")+".business.json");
    assertThat(Files.exists(output)).isFalse();Files.createDirectories(output.toAbsolutePath().getParent());json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(),report);
  }

  @Test void committedBusinessDoesNotDependOnDiagnosticsAvailability() throws Exception {
    Path output=Path.of(System.getProperty("event.audit.output","target/r14-diagnostics.json"));
    assertThat(Files.exists(output)).isFalse();
    assertThat(jdbc.queryForObject("SELECT DATABASE()",String.class)).isEqualTo("eventfulfill_r14_diag");
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='consumer_failure_r14_hold'",Integer.class)).isZero();
    double warmOk=counter("ok");String warm=emit();org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(()->db.received("rocketmq",warm)==1&&counter("ok")>warmOk);
    double retries=counter("retry"),ok=counter("ok");boolean renamed=false;String id=null;
    boolean expectRetry=Boolean.getBoolean("event.audit.expectDiagnosticRetry");
    var report=new LinkedHashMap<String,Object>();
    report.put("scope","Actual real-broker delivery and MySQL table-unavailable fault in disposable test schema; no mocked business transaction");
    try {
      jdbc.execute("RENAME TABLE consumer_failure TO consumer_failure_r14_hold");renamed=true;
      id=emit();final String event=id;
      org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(()->db.received("rocketmq",event)==1);
      org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(()->expectRetry?counter("retry")>retries:counter("ok")>ok);
      report.put("event",id);report.put("expected_old_retry",expectRetry);report.put("business_receipts",db.received("rocketmq",id));
      report.put("notifications",jdbc.queryForObject("SELECT COUNT(*) FROM notification WHERE event_id=?",Integer.class,id));
      report.put("retry_delta_while_diagnostics_missing",counter("retry")-retries);
      report.put("ok_delta_while_diagnostics_missing",counter("ok")-ok);
      if(!expectRetry)assertThat(counter("retry")-retries).isZero();
    } finally {
      if(renamed)jdbc.execute("RENAME TABLE consumer_failure_r14_hold TO consumer_failure");
      report.put("diagnostics_table_restored",jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='consumer_failure'",Integer.class)==1);
      Files.createDirectories(output.toAbsolutePath().getParent());json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(),report);
    }
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(25)).until(()->counter("ok")>ok);
    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM notification WHERE event_id=?",Integer.class,id)).isEqualTo(1);
    report.put("final_business_notifications",1);report.put("eventual_success_ack_observed",true);
    json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(),report);
  }
}
