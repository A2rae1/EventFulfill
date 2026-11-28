package cn.hm.event;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@EnabledIfEnvironmentVariable(named="OPTIMIZATION_AUDIT_REAL",matches="true")
class OptimizationAuditMySqlTest extends OptimizationAuditTest {
  @org.springframework.beans.factory.annotation.Autowired
  org.springframework.data.redis.core.StringRedisTemplate redis;
  @DynamicPropertySource static void database(DynamicPropertyRegistry p) {
    p.add("spring.datasource.url",()->"jdbc:mysql://127.0.0.1:13416/event_audit?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true");
    p.add("spring.datasource.driver-class-name",()->"com.mysql.cj.jdbc.Driver");
    p.add("spring.datasource.username",()->"audit");
    p.add("spring.datasource.password",()->"audit-disposable-only");
  }

  @org.junit.jupiter.api.Test void realRedisPauseForwardsReadsToRealMySql() throws Exception {
    var activity=booking.createActivity("outage-audit","outage","");
    var created=booking.createSession("outage-audit",activity.id(),"outage",7,0,600);
    var s=booking.publish("outage-audit",created.id());
    var reads=new java.util.concurrent.atomic.AtomicInteger();
    var counting=(cn.hm.event.persistence.EventMapper)java.lang.reflect.Proxy.newProxyInstance(
        getClass().getClassLoader(),new Class<?>[]{cn.hm.event.persistence.EventMapper.class},(proxy,method,args)->{
          if(method.getName().equals("session"))reads.incrementAndGet();
          try{return method.invoke(db,args);}catch(java.lang.reflect.InvocationTargetException error){throw error.getCause();}
        });
    @SuppressWarnings("unchecked")
    org.springframework.beans.factory.ObjectProvider<org.redisson.api.RedissonClient> locks=org.mockito.Mockito.mock(org.springframework.beans.factory.ObjectProvider.class);
    var catalog=new cn.hm.event.domain.SessionCatalog(counting,redis,new com.fasterxml.jackson.databind.ObjectMapper(),locks,true);
    org.assertj.core.api.Assertions.assertThat(redis.getConnectionFactory().getConnection().ping()).isEqualTo("PONG");
    var pool=java.util.concurrent.Executors.newFixedThreadPool(8);
    var pause=new ProcessBuilder("docker","pause","internship-optimization-audit-redis-1").start();
    org.assertj.core.api.Assertions.assertThat(pause.waitFor()).isZero();
    long start=System.nanoTime();
    try {
      java.util.List<java.util.concurrent.Callable<cn.hm.event.domain.Rows.Session>> calls=new java.util.ArrayList<>();
      for(int i=0;i<40;i++)calls.add(()->catalog.get(s.id()));
      for(var result:pool.invokeAll(calls))org.assertj.core.api.Assertions.assertThat(result.get(15,java.util.concurrent.TimeUnit.SECONDS).id()).isEqualTo(s.id());
      org.assertj.core.api.Assertions.assertThat(reads.get()).isEqualTo(1);
      System.out.println("FIX E-REAL-CACHE paused real Redis; 40 reads -> 1 real MySQL load; batch_ms="+java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start));
    } finally {
      new ProcessBuilder("docker","unpause","internship-optimization-audit-redis-1").start().waitFor();
      pool.shutdownNow();
    }
  }

  @org.junit.jupiter.api.Test void differentSessionsAcceptWithoutMissingKeyLockingReads() throws Exception {
    var activity=booking.createActivity("gap-audit","gap","");
    var first=booking.publish("gap-audit",booking.createSession("gap-audit",activity.id(),"a",2,0,600).id());
    var second=booking.publish("gap-audit",booking.createSession("gap-audit",activity.id(),"b",2,0,600).id());
    String prefix="000-gap-"+java.util.UUID.randomUUID();
    var pool=java.util.concurrent.Executors.newFixedThreadPool(2);
    try {
      var futures=new java.util.ArrayList<java.util.concurrent.Future<String>>();
      for(int i=0;i<2;i++) {
        final int n=i;
        futures.add(pool.submit(()->{
          booking.submit(prefix+"-"+n,n==0?first.id():second.id(),java.util.UUID.randomUUID().toString());
          return "accepted";
        }));
      }
      var outcomes=new java.util.ArrayList<String>();
      for(var f:futures)outcomes.add(f.get(10,java.util.concurrent.TimeUnit.SECONDS));
      org.assertj.core.api.Assertions.assertThat(outcomes).containsExactly("accepted","accepted");
      System.out.println("FIX E-GAP distinct sessions/users/keys accepted=2");
    } finally {pool.shutdownNow();}
  }

  @org.junit.jupiter.api.Test void summaryJdbcTimeoutReleasesWorkerAndServerQuery() {
    var activity=booking.createActivity("summary-timeout-audit","timeout","");
    var s=booking.createSession("summary-timeout-audit",activity.id(),"timeout",1,0,600);
    var source=new org.springframework.jdbc.core.JdbcTemplate(jdbc.getDataSource());
    source.setQueryTimeout(2);
    var reachedServer=new java.util.concurrent.CountDownLatch(1);
    var executor=cn.hm.event.domain.AsyncWork.pool(1,1,4);
    executor.initialize();
    String marker="summary-r3-"+s.id();
    var service=new cn.hm.event.domain.BatchSummaries(db,id->{
      reachedServer.countDown();
      source.queryForObject("SELECT SLEEP(12) /* "+marker+" */",Integer.class);
      return null;
    },executor);
    var caller=java.util.concurrent.Executors.newSingleThreadExecutor();
    long start=System.nanoTime();
    try {
      var response=caller.submit(()->service.load(s.ownerId(),java.util.List.of(s.id())));
      org.assertj.core.api.Assertions.assertThat(reachedServer.await(3,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      org.assertj.core.api.Assertions.assertThat(response.get(5,java.util.concurrent.TimeUnit.SECONDS).get(0).status())
          .isEqualTo("UNAVAILABLE");
      long responseMs=java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start);
      org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(4)).until(()->
          executor.getActiveCount()==0 && jdbc.queryForObject(
              "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE INFO LIKE ? AND ID<>CONNECTION_ID()",
              Integer.class,"%"+marker+"%") == 0);
      System.out.println("R3 JDBC_TIMEOUT response_ms="+responseMs+" released_ms="+
          java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-start));
    } catch(Exception error) {
      throw new AssertionError("Timed-out summary did not release its resources",error);
    } finally {
      caller.shutdownNow();
      executor.shutdown();
    }
  }
}
