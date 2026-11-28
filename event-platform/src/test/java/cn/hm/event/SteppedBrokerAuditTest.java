package cn.hm.event;

import cn.hm.event.domain.BookingService;
import cn.hm.event.persistence.EventMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import static org.assertj.core.api.Assertions.*;

/** Real SQL/broker service-boundary probe. No HTTP, scanner or direct allocation. */
@EnabledIfEnvironmentVariable(named="EVENT_R16_REAL",matches="true")
@ActiveProfiles("test")
@SpringBootTest(properties={"app.messaging=rocketmq","app.jobs-enabled=false","app.reconcile-enabled=false",
    "app.mq-topic=event_r16_native_v1","app.mq-consumer-group=event-r16-native",
    "spring.datasource.url=jdbc:mysql://127.0.0.1:13406/eventfulfill_r16_native?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true",
    "spring.datasource.username=eventfulfill","spring.datasource.password=${EVENT_DB_PASSWORD}",
    "spring.datasource.driver-class-name=com.mysql.cj.jdbc.Driver"})
class SteppedBrokerAuditTest {
  @MockitoSpyBean BookingService booking;
  @Autowired EventMapper db;
  @Autowired JdbcTemplate jdbc;
  @Autowired ObjectMapper json;

  private static Map<String,Double> stats(List<Double> input) {
    var values=new ArrayList<>(input);Collections.sort(values);
    return Map.of("p50",values.get((values.size()-1)/2),"p95",values.get((int)Math.ceil(values.size()*.95)-1),"max",values.get(values.size()-1));
  }

  static long arrivalNanos(int i) {
    if(i<80)return i*1_000_000_000L/4;
    if(i<240)return 20_000_000_000L+(i-80)*1_000_000_000L/8;
    return 40_000_000_000L+(i-240)*1_000_000_000L/12;
  }

  @Test void sustainedHotAndSpreadArrivalsReachBusinessAndMessageCompletion() throws Exception {
    Path output=Path.of(System.getProperty("event.audit.output","target/r16-broker.json"));
    if(Files.exists(output))throw new IllegalStateException("Preserve previous load evidence");
    var report=new LinkedHashMap<String,Object>();var results=new ArrayList<Map<String,Object>>();
    report.put("scope","Real MySQL/RocketMQ; 480 scheduled arrivals per scenario at4/8/12 per second,20s each,60s total; no HTTP/reconcile; completion is poll-observed, not exact broker processing time");
    report.put("scenarios",results);report.put("source_phase",System.getProperty("event.audit.phase","unspecified"));
    // A new RocketMQ topic/group can need an initial rebalance. Keep that cold
    // delay separate rather than attributing it to hot-session business locking.
    String warm="warm-"+UUID.randomUUID();var wa=booking.createActivity(warm,"warmup","");
    var ws=booking.createSession(warm,wa.id(),"warmup",1,0,300);booking.publish(warm,ws.id());
    long warmBegin=System.nanoTime();var wb=booking.submit(warm,ws.id(),UUID.randomUUID().toString());
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(()->db.request(wb.id()).status().equals("HELD"));
    report.put("broker_warmup_seconds",(System.nanoTime()-warmBegin)/1e9);
    var cutoff=booking.now();
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(()->jdbc.queryForObject(
        "SELECT COUNT(*) FROM outbox_event e LEFT JOIN consumer_receipt r ON r.consumer_name='rocketmq' AND r.event_id=e.id LEFT JOIN booking_order o ON e.topic='ORDER_DEADLINE' AND o.id=e.aggregate_id WHERE e.available_at<=? AND (e.topic<>'ORDER_DEADLINE' OR o.expires_at<=?) AND r.event_id IS NULL",Integer.class,cutoff,cutoff)==0);
    report.put("old_due_messages_drained_before_measurement",true);
    String due="expiry-"+UUID.randomUUID();var da=booking.createActivity(due,"actual deadline","");
    var ds=booking.createSession(due,da.id(),"actual deadline",1,200,4);booking.publish(due,ds.id());
    var first=booking.submit(due+"-first",ds.id(),UUID.randomUUID().toString());
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(()->db.request(first.id()).status().equals("HELD"));
    var held=db.request(first.id());var deadline=db.order(held.orderId()).expiresAt();
    var next=booking.submit(due+"-next",ds.id(),UUID.randomUUID().toString());
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(()->db.request(next.id()).status().equals("WAITING"));
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(25)).until(()->db.order(held.orderId()).status().equals("EXPIRED")&&db.request(next.id()).status().equals("HELD"));
    double lag=java.time.Duration.between(deadline,booking.now()).toMillis();
    var expiry=new LinkedHashMap<String,Object>();expiry.put("lag_ms_poll_observed",lag);expiry.put("released_once",db.session(ds.id()).used()==1);expiry.put("order_status",db.order(held.orderId()).status());expiry.put("waiter_status",db.request(next.id()).status());expiry.put("scanner_enabled",false);
    report.put("real_expiry",expiry);assertThat(lag).isGreaterThanOrEqualTo(0);assertThat(db.session(ds.id()).used()).isEqualTo(1);
    if(Boolean.getBoolean("event.audit.expiryOnly")) {
      report.put("scope","Real MySQL/RocketMQ real-clock expiry only; scanner disabled; no arrival-load scenario");
      Files.createDirectories(output.toAbsolutePath().getParent());json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(),report);return;
    }
    for(int sessionCount:new int[]{1,8}) {
      String prefix="r16-"+UUID.randomUUID();var activity=booking.createActivity(prefix,"load","");
      var sessions=new ArrayList<String>();
      for(int i=0;i<sessionCount;i++) {
        var s=booking.createSession(prefix,activity.id(),"load",24/sessionCount,200,300);
        sessions.add(booking.publish(prefix,s.id()).id());
      }
      org.mockito.Mockito.clearInvocations(booking);
      var accepted=new ConcurrentHashMap<String,Long>();var completed=new ConcurrentHashMap<String,Long>();
      var starts=new ConcurrentHashMap<String,Long>();var acceptance=new ConcurrentLinkedQueue<Double>();
      var errors=new ConcurrentLinkedQueue<String>();var stop=new AtomicBoolean(false);
      var poller=Executors.newSingleThreadExecutor();var arrivals=Executors.newScheduledThreadPool(4);
      long begin=System.nanoTime();
      var polling=poller.submit(()->{
        while(!stop.get()) {
          for(var row:jdbc.queryForList("SELECT id,status FROM booking_request WHERE user_id LIKE ?",prefix+"-%")) {
            String id=(String)row.get("id");
            if(accepted.containsKey(id)&&!row.get("status").equals("ACCEPTED"))completed.putIfAbsent(id,System.nanoTime());
          }
          try{Thread.sleep(50);}catch(InterruptedException e){Thread.currentThread().interrupt();return;}
        }
      });
      try {
        var futures=new ArrayList<ScheduledFuture<?>>();
        for(int i=0;i<480;i++) {
          final int n=i;
          futures.add(arrivals.schedule(()->{
            long start=System.nanoTime();
            try {
              var b=booking.submit(prefix+"-"+n,sessions.get(n%sessionCount),UUID.randomUUID().toString());
              long end=System.nanoTime();starts.put(b.id(),start);accepted.put(b.id(),end);
              acceptance.add((end-start)/1_000_000.0);
            }catch(Exception e){errors.add(e.getClass().getSimpleName());}
          },arrivalNanos(i),TimeUnit.NANOSECONDS));
        }
        for(var f:futures)f.get(30,TimeUnit.SECONDS);
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(()->completed.size()==accepted.size());
        long businessComplete=System.nanoTime();
        String marks=String.join(",",Collections.nCopies(sessions.size(),"?"));
        String outstanding="SELECT COUNT(*) FROM outbox_event e LEFT JOIN consumer_receipt r ON r.consumer_name='rocketmq' AND r.event_id=e.id WHERE e.topic='BOOKING_ACCEPTED' AND e.payload IN ("+marks+") AND r.event_id IS NULL";
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(()->jdbc.queryForObject(outstanding,Integer.class,sessions.toArray())==0);
        long drained=System.nanoTime();
        var total=new ArrayList<Double>();var async=new ArrayList<Double>();
        accepted.forEach((id,t)->{total.add((completed.get(id)-starts.get(id))/1_000_000.0);async.add((completed.get(id)-t)/1_000_000.0);});
        long allocations=org.mockito.Mockito.mockingDetails(booking).getInvocations().stream().filter(v->v.getMethod().getName().equals("allocate")).count();
        var item=new LinkedHashMap<String,Object>();item.put("jvm_heap_used_bytes_observed",Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory());item.put("live_thread_count",java.lang.management.ManagementFactory.getThreadMXBean().getThreadCount());item.put("arrival_rates",List.of(4,8,12));item.put("arrival_phase_seconds",20);item.put("sessions",sessionCount);item.put("accepted",accepted.size());item.put("errors",errors);item.put("accept_ms",stats(new ArrayList<>(acceptance)));item.put("observed_request_to_final_ms",stats(total));item.put("observed_async_ms",stats(async));item.put("all_final_seconds",(businessComplete-begin)/1e9);item.put("wakeups_drained_seconds",(drained-begin)/1e9);item.put("allocation_transactions",allocations);
        item.put("wakeups",jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE topic='BOOKING_ACCEPTED' AND payload IN ("+marks+")",Integer.class,sessions.toArray()));
        item.put("states",jdbc.queryForList("SELECT status,COUNT(*) n FROM booking_request WHERE user_id LIKE ? GROUP BY status",prefix+"-%"));
        results.add(item);Files.createDirectories(output.toAbsolutePath().getParent());json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(),report);
        assertThat(errors).isEmpty();assertThat(accepted).hasSize(480);assertThat(completed).hasSize(480);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM booking_request WHERE user_id LIKE ? AND status='HELD'",Integer.class,prefix+"-%")).isEqualTo(24);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM booking_request WHERE user_id LIKE ? AND status='WAITING'",Integer.class,prefix+"-%")).isEqualTo(456);
        for(String s:sessions) {
          assertThat(db.session(s).used()).isEqualTo(24/sessionCount);
          assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM allocation WHERE session_id=? AND status='HELD'",Integer.class,s)).isEqualTo(24/sessionCount);
        }
        System.out.println("R16 LOAD "+json.writeValueAsString(item));
      } finally {
        stop.set(true);arrivals.shutdownNow();poller.shutdownNow();
        arrivals.awaitTermination(5,TimeUnit.SECONDS);poller.awaitTermination(5,TimeUnit.SECONDS);
        if(polling.isDone())polling.get();
      }
    }
  }
}
