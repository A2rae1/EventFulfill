package cn.hm.event;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@EnabledIfEnvironmentVariable(named="ALLOCATION_LANE_MYSQL_TEST",matches="true")
class AllocationSchedulerMySqlTest extends AllocationSchedulerTest {
  @DynamicPropertySource static void mysql(DynamicPropertyRegistry p) {
    if ("true".equals(System.getenv("ALLOCATION_LANE_COMPOSE"))) {
      p.add("spring.datasource.url",()->"jdbc:mysql://127.0.0.1:13406/eventfulfill_test?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true");
      p.add("spring.datasource.driver-class-name",()->"com.mysql.cj.jdbc.Driver");
      p.add("spring.datasource.username",()->"eventfulfill");
      p.add("spring.datasource.password",()->System.getenv("EVENT_DB_PASSWORD"));
      return;
    }
    p.add("spring.datasource.url",()->"jdbc:mysql://127.0.0.1:13416/event_lane_audit?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true");
    p.add("spring.datasource.driver-class-name",()->"com.mysql.cj.jdbc.Driver");
    p.add("spring.datasource.username",()->"audit");
    p.add("spring.datasource.password",()->"audit-disposable-only");
  }
}
