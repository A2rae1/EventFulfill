package cn.hm.event;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@EnabledIfEnvironmentVariable(named="OPTIMIZATION_AUDIT_REAL",matches="true")
@org.springframework.context.annotation.Import(MqRecoveryIntegrationTest.Config.class)
class OptimizationAuditMqTest extends MqRecoveryIntegrationTest {
  @org.springframework.beans.factory.annotation.Autowired cn.hm.event.messaging.RocketMqAdapter adapter;
  @org.springframework.beans.factory.annotation.Autowired io.micrometer.core.instrument.MeterRegistry metrics;
  @org.springframework.beans.factory.annotation.Autowired org.springframework.transaction.support.TransactionTemplate transaction;
  private void drainPublishBacklog() {
    org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).until(()->
      jdbc.queryForObject("SELECT COUNT(*) FROM outbox_event WHERE status IN ('PENDING','SENDING') AND available_at<=?",Integer.class,clock.now())==0);
  }
  @DynamicPropertySource static void database(DynamicPropertyRegistry p) {
    p.add("spring.datasource.url",()->"jdbc:mysql://127.0.0.1:13416/event_mq_audit?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true");
    p.add("spring.datasource.driver-class-name",()->"com.mysql.cj.jdbc.Driver");
    p.add("spring.datasource.username",()->"audit");
    p.add("spring.datasource.password",()->"audit-disposable-only");
  }

  @org.junit.jupiter.api.Test void batchSendReducesBrokerRequestsAndKeepsEveryBusinessIdentity() {
    try {
      for (int size : new int[]{1,32,32,1}) {
        drainPublishBacklog();
        org.springframework.test.util.ReflectionTestUtils.setField(adapter,"publishBatchSize",size);
        var ids=new java.util.ArrayList<String>();
        var before=metrics.counter("event.outbox.send.requests").count();
        transaction.executeWithoutResult(status->{
          for(int i=0;i<96;i++) {
            String id=java.util.UUID.randomUUID().toString();
            ids.add(id);
            db.outbox(id,"ORDER_HELD",id,"batch-probe-"+id,clock.now());
          }
        });
        long start=System.nanoTime();
        adapter.dispatch();
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).untilAsserted(()->{
          for(String id:ids) {
            org.assertj.core.api.Assertions.assertThat(db.received("rocketmq",id)).isEqualTo(1);
            org.assertj.core.api.Assertions.assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM notification WHERE event_id=?",Integer.class,id)).isEqualTo(1);
          }
        });
        double requests=metrics.counter("event.outbox.send.requests").count()-before;
        System.out.println("R4 BROKER batch_size="+size+" logical_messages=96 send_requests="+requests
            +" complete_ms="+(System.nanoTime()-start)/1_000_000.0);
        org.assertj.core.api.Assertions.assertThat(requests).isLessThanOrEqualTo(size==1?96:4);
      }
    } finally {
      org.springframework.test.util.ReflectionTestUtils.setField(adapter,"publishBatchSize",32);
    }
  }

  @org.junit.jupiter.api.Test void realBrokerHotAndSpreadBookingProbe() throws Exception {
    for(int sessionCount:new int[]{1,10}) {
      var activity=clock.createActivity("mq-load-audit","load","");
      var sessions=new java.util.ArrayList<String>();
      for(int i=0;i<sessionCount;i++) {
        var s=clock.createSession("mq-load-audit",activity.id(),"load",20/sessionCount,0,600);
        sessions.add(clock.publish("mq-load-audit",s.id()).id());
      }
      var latencies=new java.util.concurrent.ConcurrentLinkedQueue<Long>();
      var requests=new java.util.concurrent.ConcurrentLinkedQueue<String>();
      var failures=new java.util.TreeMap<Integer,Integer>();
      var pool=java.util.concurrent.Executors.newFixedThreadPool(12);
      long start=System.nanoTime();
      try {
        var calls=new java.util.ArrayList<java.util.concurrent.Callable<Void>>();
        for(int i=0;i<100;i++) {
          final int n=i;
          calls.add(()->{
            long begin=System.nanoTime();
            try {
              var b=clock.submit("mq-audit-"+sessions.get(0)+"-"+n,sessions.get(n%sessionCount),java.util.UUID.randomUUID().toString());
              requests.add(b.id());return null;
            } finally {latencies.add(System.nanoTime()-begin);}
          });
        }
        for(var f:pool.invokeAll(calls)) {
          try {f.get(20,java.util.concurrent.TimeUnit.SECONDS);}
          catch(java.util.concurrent.ExecutionException error) {
            int code=-1;
            for(Throwable cause=error;cause!=null;cause=cause.getCause())if(cause instanceof java.sql.SQLException sql){code=sql.getErrorCode();break;}
            failures.merge(code,1,Integer::sum);
          }
        }
        long accepted=System.nanoTime();
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(60)).pollInterval(java.time.Duration.ofMillis(150)).until(()->
          jdbc.queryForObject("SELECT COUNT(*) FROM booking_request WHERE user_id LIKE ? AND status='ACCEPTED'",Integer.class,"mq-audit-"+sessions.get(0)+"-%")==0);
        long completed=System.nanoTime();
        // Completion of one allocation batch is different from draining all wake-up
        // messages. Read the producer birth time from the real broker to split the tail.
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(60)).until(()->
          jdbc.queryForObject("SELECT COUNT(*) FROM consumer_receipt WHERE consumer_name='rocketmq' AND event_id IN (SELECT id FROM outbox_event WHERE topic='BOOKING_ACCEPTED' AND aggregate_id IN (SELECT id FROM booking_request WHERE user_id LIKE ?))",Integer.class,"mq-audit-"+sessions.get(0)+"-%")==requests.size());
        var arrivals=new java.util.HashMap<String,Long>();
        var pull=new org.apache.rocketmq.client.consumer.DefaultMQPullConsumer("stage-probe-"+java.util.UUID.randomUUID());
        pull.setNamesrvAddr("127.0.0.1:19876");pull.start();
        try {
          for(var queue:pull.fetchSubscribeMessageQueues("event_recovery_it_v1")) {
            long offset=pull.searchOffset(queue,System.currentTimeMillis()-120_000);
            long max=pull.maxOffset(queue);
            while(offset<max) {
              var result=pull.pull(queue,"BOOKING_ACCEPTED",offset,256);
              if(result.getNextBeginOffset()<=offset)break;
              offset=result.getNextBeginOffset();
              if(result.getMsgFoundList()!=null)for(var message:result.getMsgFoundList())
                if(requests.contains(json.readTree(message.getBody()).path("aggregate").asText()))arrivals.put(message.getKeys(),message.getBornTimestamp());
            }
          }
        } finally {pull.shutdown();}
        var toSend=new java.util.ArrayList<Long>();var brokerWait=new java.util.ArrayList<Long>();var work=new java.util.ArrayList<Long>();
        for(var row:jdbc.queryForList("SELECT id,created_at FROM outbox_event WHERE topic='BOOKING_ACCEPTED' AND aggregate_id IN (SELECT id FROM booking_request WHERE user_id LIKE ?)","mq-audit-"+sessions.get(0)+"-%")) {
          String id=(String)row.get("id");var delivery=consumer.delivery(id);var born=arrivals.get(id);
          org.assertj.core.api.Assertions.assertThat(delivery).as("observed consumer for %s",id).isNotNull();
          org.assertj.core.api.Assertions.assertThat(born).as("broker birth time for %s",id).isNotNull();
          var created=((java.sql.Timestamp)row.get("created_at")).toInstant().toEpochMilli();
          org.assertj.core.api.Assertions.assertThat(born-created).as("UTC producer latency").isGreaterThanOrEqualTo(-10L);
          toSend.add(born-created);brokerWait.add(delivery[0]-born);work.add(delivery[1]-delivery[0]);
        }
        for(var stage:java.util.Map.of("create_to_send",toSend,"send_to_consume",brokerWait,"consumer_work",work).entrySet()) {
          stage.getValue().sort(Long::compareTo);
          System.out.println("R4 STAGE sessions="+sessionCount+" name="+stage.getKey()+" count="+stage.getValue().size()+" p50_ms="+stage.getValue().get(49)+" p95_ms="+stage.getValue().get(94)+" max_ms="+stage.getValue().get(99));
        }
        int held=jdbc.queryForObject("SELECT COUNT(*) FROM booking_request WHERE user_id LIKE ? AND status='HELD'",Integer.class,"mq-audit-"+sessions.get(0)+"-%");
        int waiting=jdbc.queryForObject("SELECT COUNT(*) FROM booking_request WHERE user_id LIKE ? AND status='WAITING'",Integer.class,"mq-audit-"+sessions.get(0)+"-%");
        org.assertj.core.api.Assertions.assertThat(held).isBetween(0,20);
        org.assertj.core.api.Assertions.assertThat(held+waiting).isEqualTo(requests.size());
        var sorted=latencies.stream().sorted().toList();
        System.out.println("AUDIT E-REAL-MQ sessions="+sessionCount+" attempted=100 accepted="+requests.size()+" failures_by_mysql_code="+failures+" threads=12 held="+held+" waiting="+waiting+
          " all_attempt_service_p50_ms="+sorted.get(49)/1_000_000.0+" all_attempt_service_p95_ms="+sorted.get(94)/1_000_000.0+
          " all_accepted_ms="+(accepted-start)/1_000_000.0+" all_allocated_observed_ms="+(completed-start)/1_000_000.0);
        org.assertj.core.api.Assertions.assertThat(failures).as("real booking errors must be repaired before claiming concurrent acceptance succeeds").isEmpty();
      } finally {pool.shutdownNow();}
    }
  }

  @org.junit.jupiter.api.Test void databaseBatchingWithTheSameBrokerBatchHasFewerStoreCalls() {
    try {
      org.springframework.test.util.ReflectionTestUtils.setField(adapter,"publishBatchSize",32);
      for(boolean enabled:new boolean[]{false,true,true,false}) {
        drainPublishBacklog();
        org.springframework.test.util.ReflectionTestUtils.setField(adapter,"databaseBatchEnabled",enabled);
        var ids=new java.util.ArrayList<String>();
        double before=metrics.counter("event.outbox.store.requests").count();
        transaction.executeWithoutResult(status->{for(int i=0;i<96;i++) {
          String id=java.util.UUID.randomUUID().toString();ids.add(id);
          db.outbox(id,"ORDER_HELD",id,"db-batch-probe",clock.now());
        }});
        long start=System.nanoTime();adapter.dispatch();
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).untilAsserted(()->{
          for(String id:ids) {
            org.assertj.core.api.Assertions.assertThat(db.received("rocketmq",id)).isEqualTo(1);
            org.assertj.core.api.Assertions.assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM notification WHERE event_id=?",Integer.class,id)).isEqualTo(1);
          }
        });
        double calls=metrics.counter("event.outbox.store.requests").count()-before;
        System.out.println("R4 STORE db_batch="+enabled+" mq_batch=32 logical_messages=96 lease_ack_sql="+calls+" complete_ms="+(System.nanoTime()-start)/1_000_000.0);
        // The scheduler and explicit probe may contend for the same candidates;
        // failed lease attempts are real SQL calls and remain in this measurement.
        org.assertj.core.api.Assertions.assertThat(calls).isLessThanOrEqualTo(enabled?15:288);
      }
    } finally {org.springframework.test.util.ReflectionTestUtils.setField(adapter,"databaseBatchEnabled",true);}
  }
}
