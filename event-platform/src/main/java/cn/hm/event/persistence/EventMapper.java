package cn.hm.event.persistence;

import cn.hm.event.domain.Rows.*;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import org.apache.ibatis.annotations.*;

/**
 * Session row is the serialization point. Always lock it before changing claims/orders/capacity.
 */
public interface EventMapper {
  @Insert("INSERT INTO booking_idempotency(user_id,idem_key,session_id) VALUES(#{user},#{key},#{session}) ON DUPLICATE KEY UPDATE user_id=VALUES(user_id)")
  int reserveBookingKey(@Param("user") String user,@Param("key") String key,@Param("session") String session);

  @Select("SELECT session_id,request_id FROM booking_idempotency WHERE user_id=#{user} AND idem_key=#{key} FOR UPDATE")
  Map<String,Object> bookingKey(@Param("user") String user,@Param("key") String key);

  @Select("SELECT b.* FROM booking_idempotency i JOIN booking_request b ON b.id=i.request_id"
      + " AND b.user_id=i.user_id AND b.session_id=i.session_id WHERE i.user_id=#{user} AND i.idem_key=#{key}")
  Booking submittedBooking(@Param("user") String user, @Param("key") String key);

  @Update("UPDATE booking_idempotency SET request_id=#{request} WHERE user_id=#{user} AND idem_key=#{key}")
  int bindBookingKey(@Param("user") String user,@Param("key") String key,@Param("request") String request);
  @Insert("INSERT INTO activity VALUES(#{id},#{ownerId},#{title},#{description},#{createdAt})")
  int insertActivity(Activity row);

  @Select("SELECT * FROM activity WHERE id=#{id}")
  Activity activity(String id);

  @Select("SELECT * FROM activity ORDER BY created_at DESC LIMIT 100")
  List<Activity> activities();

  @Insert(
      "INSERT INTO event_session"
          + " VALUES(#{id},#{activityId},#{ownerId},#{title},#{capacity},0,#{priceCents},#{holdSeconds},false,0)")
  int insertSession(Session row);

  @Select("SELECT * FROM event_session WHERE id=#{id}")
  Session session(String id);

  record SessionScope(String requestedId, String ownerId) {}

  @Select({"<script>",
      "SELECT requested.id AS requested_id, s.owner_id FROM (",
      "<foreach collection='ids' item='id' separator=' UNION ALL '>",
      "SELECT CONCAT('', #{id}) AS id",
      "</foreach>",
      ") requested JOIN event_session s ON s.id=requested.id",
      "</script>"})
  List<SessionScope> sessionScopes(@Param("ids") List<String> ids);

  @Select("SELECT * FROM event_session WHERE id=#{id} FOR UPDATE")
  Session lockSession(String id);

  @Select("SELECT * FROM event_session WHERE published=true ORDER BY id LIMIT 100")
  List<Session> sessions();

  @Update("UPDATE event_session SET published=true,version=version+1 WHERE id=#{id}")
  int publish(String id);

  @Update("UPDATE event_session SET used=used+1,version=version+1 WHERE id=#{id} AND used<capacity")
  int take(String id);

  @Update("UPDATE event_session SET used=used-1,version=version+1 WHERE id=#{id} AND used>0")
  int release(String id);

  @Insert(
      "INSERT INTO booking_request(id,session_id,user_id,idem_key,status,created_at)"
          + " VALUES(#{id},#{sessionId},#{userId},#{idemKey},'ACCEPTED',#{createdAt})")
  int insertRequest(Booking row);

  @Select("SELECT * FROM booking_request WHERE id=#{id}")
  Booking request(String id);

  // A settled individual request can still provide a useful wakeup for newer committed requests.
  @Select("SELECT EXISTS(SELECT 1 FROM booking_request WHERE id=#{id} AND session_id=#{sessionId}"
      + " AND status IN ('WAITING','HELD','CONFIRMED','CANCELLED','EXPIRED','REFUNDED'))"
      + " AND NOT EXISTS(SELECT 1 FROM booking_request WHERE session_id=#{sessionId} AND status='ACCEPTED')")
  boolean redundantBookingWakeup(@Param("id") String id, @Param("sessionId") String sessionId);

  @Select("SELECT * FROM booking_request WHERE id=#{id} FOR UPDATE")
  Booking currentRequest(String id);

  @Select("SELECT * FROM booking_request WHERE user_id=#{userId} AND idem_key=#{key}")
  Booking byKey(@Param("userId") String userId, @Param("key") String key);

  @Select("SELECT * FROM booking_request WHERE user_id=#{userId} AND idem_key=#{key} FOR UPDATE")
  Booking currentByKey(@Param("userId") String userId, @Param("key") String key);

  @Select(
      "SELECT b.* FROM active_claim c JOIN booking_request b ON b.id=c.request_id WHERE"
          + " c.session_id=#{sessionId} AND c.user_id=#{userId}")
  Booking active(@Param("sessionId") String sessionId, @Param("userId") String userId);

  @Select(
      "SELECT b.* FROM active_claim c JOIN booking_request b ON b.id=c.request_id WHERE"
          + " c.session_id=#{sessionId} AND c.user_id=#{userId} FOR UPDATE")
  Booking currentActive(@Param("sessionId") String sessionId, @Param("userId") String userId);

  @Select(
      "SELECT * FROM booking_request WHERE session_id=#{sessionId} AND status='ACCEPTED' ORDER BY"
          + " seq FOR UPDATE")
  List<Booking> pending(String sessionId);

  @Select("SELECT * FROM booking_request WHERE session_id=#{sessionId} AND status='ACCEPTED' ORDER BY seq LIMIT #{limit} FOR UPDATE")
  List<Booking> pendingBatch(@Param("sessionId") String sessionId, @Param("limit") int limit);

  @Select("SELECT * FROM booking_request WHERE user_id=#{userId} ORDER BY seq DESC LIMIT 100")
  List<Booking> mine(String userId);

  @Insert("INSERT INTO active_claim VALUES(#{sessionId},#{userId},#{requestId})")
  int claim(
      @Param("sessionId") String sessionId,
      @Param("userId") String userId,
      @Param("requestId") String requestId);

  @Delete("DELETE FROM active_claim WHERE request_id=#{id}")
  int unclaim(String id);

  @Update("UPDATE booking_request SET status=#{status},order_id=#{orderId} WHERE id=#{id}")
  int requestState(
      @Param("id") String id, @Param("status") String status, @Param("orderId") String orderId);

  @Insert(
      "INSERT INTO booking_order"
          + " VALUES(#{id},#{requestId},#{sessionId},#{userId},#{status},#{kind},#{priceCents},#{expiresAt},0)")
  int insertOrder(Order row);

  @Select("SELECT * FROM booking_order WHERE id=#{id}")
  Order order(String id);

  @Select("SELECT * FROM booking_order WHERE id=#{id} FOR UPDATE")
  Order currentOrder(String id);

  @Select(
      "SELECT * FROM booking_order WHERE status='HELD' AND expires_at<=#{now} ORDER BY expires_at"
          + " LIMIT 200")
  List<Order> expired(LocalDateTime now);

  @Update(
      "UPDATE booking_order SET status=#{next},version=version+1 WHERE id=#{id} AND"
          + " status=#{expected}")
  int orderState(
      @Param("id") String id, @Param("expected") String expected, @Param("next") String next);

  @Insert("INSERT INTO allocation VALUES(#{orderId},#{sessionId},'HELD')")
  int allocation(@Param("orderId") String orderId, @Param("sessionId") String sessionId);

  @Update("UPDATE allocation SET status=#{next} WHERE order_id=#{id} AND status=#{expected}")
  int allocationState(
      @Param("id") String id, @Param("expected") String expected, @Param("next") String next);

  @Select("SELECT status FROM allocation WHERE order_id=#{id}")
  String allocationStatus(String id);

  @Insert("""
      <script>
      INSERT INTO waitlist_entry(id,seq,request_id,session_id,user_id,status) VALUES
      <foreach collection="rows" item="row" separator=",">
      (#{row.id},#{row.seq},#{row.requestId},#{row.sessionId},#{row.userId},'WAITING')
      </foreach>
      </script>
      """)
  int insertWaitBatch(@Param("rows") List<WaitlistInsert> rows);

  @Update("""
      <script>
      UPDATE booking_request SET status='WAITING',order_id=NULL WHERE status='ACCEPTED' AND id IN
      <foreach collection="rows" item="row" open="(" close=")" separator=",">#{row.requestId}</foreach>
      </script>
      """)
  int markWaitBatch(@Param("rows") List<WaitlistInsert> rows);

  @Insert("""
      <script>
      INSERT INTO outbox_event(id,topic,aggregate_id,payload,status,attempts,available_at,created_at,trace_parent) VALUES
      <foreach collection="rows" item="row" separator=",">
      (#{row.eventId},'WAITLIST_JOINED',#{row.requestId},#{row.userId},'PENDING',0,#{now},#{now},#{parent})
      </foreach>
      </script>
      """)
  int enqueueWaitBatch(@Param("rows") List<WaitlistInsert> rows, @Param("now") LocalDateTime now,
                       @Param("parent") String parent);

  @Select(
      "SELECT * FROM waitlist_entry WHERE session_id=#{id} AND status='WAITING' ORDER BY seq LIMIT"
          + " 1 FOR UPDATE")
  WaitEntry firstWait(String id);

  @Select("SELECT * FROM waitlist_entry WHERE session_id=#{id} ORDER BY seq LIMIT 100")
  List<WaitEntry> waitlist(String id);

  @Update("UPDATE waitlist_entry SET status=#{status} WHERE request_id=#{requestId}")
  int waitState(@Param("requestId") String requestId, @Param("status") String status);

  @Insert("INSERT INTO admission_ticket VALUES(#{id},#{orderId},#{userId},#{token},'ISSUED',NULL)")
  int insertTicket(Ticket row);

  @Select("SELECT * FROM admission_ticket WHERE order_id=#{id}")
  Ticket ticketByOrder(String id);

  @Select("SELECT * FROM admission_ticket WHERE order_id=#{id} FOR UPDATE")
  Ticket currentTicketByOrder(String id);

  @Select("SELECT * FROM admission_ticket WHERE token=#{token}")
  Ticket ticketByToken(String token);

  @Select("SELECT * FROM admission_ticket WHERE token=#{token} FOR UPDATE")
  Ticket currentTicketByToken(String token);

  @Update(
      "UPDATE admission_ticket SET status=#{next},checked_at=#{now} WHERE id=#{id} AND"
          + " status=#{expected}")
  int ticketState(
      @Param("id") String id,
      @Param("expected") String expected,
      @Param("next") String next,
      @Param("now") LocalDateTime now);

  @Select("SELECT * FROM payment_event WHERE event_id=#{id}")
  Map<String, Object> payment(String id);

  @Select("SELECT * FROM payment_event WHERE event_id=#{id} FOR UPDATE")
  Map<String, Object> currentPayment(String id);

  @Insert("INSERT INTO payment_event VALUES(#{eventId},#{orderId},#{outcome},#{amount},#{now})")
  int insertPayment(
      @Param("eventId") String eventId,
      @Param("orderId") String orderId,
      @Param("outcome") String outcome,
      @Param("amount") int amount,
      @Param("now") LocalDateTime now);

  default int outbox(
      String id, String topic, String aggregateId, String payload, LocalDateTime now) {
    return insertOutbox(
        id, topic, aggregateId, payload, now, cn.hm.event.domain.TraceContext.parent());
  }

  @Insert(
      "INSERT INTO"
          + " outbox_event(id,topic,aggregate_id,payload,status,attempts,available_at,created_at,trace_parent)"
          + " VALUES(#{id},#{topic},#{aggregateId},#{payload},'PENDING',0,#{now},#{now},#{parent})")
  int insertOutbox(
      @Param("id") String id,
      @Param("topic") String topic,
      @Param("aggregateId") String aggregateId,
      @Param("payload") String payload,
      @Param("now") LocalDateTime now,
      @Param("parent") String parent);

  @Select(
      "SELECT id,topic,aggregate_id,payload,status,attempts,available_at,created_at,last_error,"
          + "lease_until,lease_token,trace_parent FROM outbox_event WHERE (status='PENDING' AND available_at<=#{now}) OR"
          + " (status='SENDING' AND lease_until<=#{now}) ORDER BY created_at LIMIT " + OUTBOX_SCAN_LIMIT)
  List<Outbox> dispatchable(LocalDateTime now);

  int OUTBOX_SCAN_LIMIT = 100;

  @Update("UPDATE outbox_event SET status='PENDING',available_at=#{at},lease_token=NULL,lease_until=NULL WHERE id=#{id} AND ((status='PENDING' AND available_at<#{at}) OR (status='SENDING' AND lease_until<=#{now}))")
  int deferLocalDeadline(@Param("id") String id, @Param("at") LocalDateTime at, @Param("now") LocalDateTime now);


  @Update(
      "UPDATE outbox_event SET"
          + " status='SENDING',lease_token=#{token},lease_until=#{until},attempts=attempts+1 WHERE"
          + " id=#{id} AND ((status='PENDING' AND available_at<=#{now}) OR (status='SENDING' AND"
          + " lease_until<=#{now}))")
  int leaseEvent(
      @Param("id") String id,
      @Param("token") String token,
      @Param("now") LocalDateTime now,
      @Param("until") LocalDateTime until);

  @Update("<script>UPDATE outbox_event SET status='SENDING',lease_token=#{token},lease_until=#{until},attempts=attempts+1 WHERE ((status='PENDING' AND available_at &lt;= #{now}) OR (status='SENDING' AND lease_until &lt;= #{now})) AND id IN <foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
  int leaseEvents(@Param("ids") List<String> ids,@Param("token") String token,@Param("now") LocalDateTime now,@Param("until") LocalDateTime until);

  @Select("<script>SELECT id FROM outbox_event WHERE status='SENDING' AND lease_token=#{token} AND id IN <foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
  List<String> leasedIds(@Param("ids") List<String> ids,@Param("token") String token);

  @Update("<script>UPDATE outbox_event SET status='SENT',last_error=NULL WHERE status='SENDING' AND lease_token=#{token} AND id IN <foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
  int sentEvents(@Param("ids") List<String> ids,@Param("token") String token);

  @Update(
      "UPDATE outbox_event SET status='SENT',last_error=NULL WHERE id=#{id} AND status='SENDING'"
          + " AND lease_token=#{token}")
  int sent(@Param("id") String id, @Param("token") String token);

  @Update(
      "UPDATE outbox_event SET status=#{status},last_error=#{error},available_at=#{next} WHERE"
          + " id=#{id} AND status='SENDING' AND lease_token=#{token}")
  int retry(
      @Param("id") String id,
      @Param("token") String token,
      @Param("status") String status,
      @Param("error") String error,
      @Param("next") LocalDateTime next);

  @Select(
      "SELECT COUNT(*) FROM consumer_receipt WHERE consumer_name=#{consumer} AND event_id=#{id}")
  int received(@Param("consumer") String consumer, @Param("id") String id);

  @Select("<script>SELECT event_id FROM consumer_receipt WHERE consumer_name=#{consumer} AND event_id IN "
      + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
  List<String> receivedIds(@Param("consumer") String consumer, @Param("ids") List<String> ids);

  @Insert("INSERT INTO consumer_receipt VALUES(#{consumer},#{id},#{now})")
  int receipt(
      @Param("consumer") String consumer, @Param("id") String id, @Param("now") LocalDateTime now);

  @Insert("<script>INSERT INTO consumer_receipt VALUES "
      + "<foreach collection='ids' item='id' separator=','>(#{consumer},#{id},#{now})</foreach></script>")
  int receiptBatch(@Param("consumer") String consumer, @Param("ids") List<String> ids,
      @Param("now") LocalDateTime now);

  @Insert("INSERT INTO notification VALUES(#{id},#{userId},#{eventId},#{message},#{now})")
  int notify(
      @Param("id") String id,
      @Param("userId") String userId,
      @Param("eventId") String eventId,
      @Param("message") String message,
      @Param("now") LocalDateTime now);

  @Select(
      "SELECT id,message,created_at FROM notification WHERE user_id=#{userId} ORDER BY created_at"
          + " DESC LIMIT 100")
  List<Map<String, Object>> notifications(String userId);

  @Insert(
      "INSERT INTO audit_event VALUES(#{id},#{actor},#{action},#{aggregateId},#{detail},#{now})")
  int audit(
      @Param("id") String id,
      @Param("actor") String actor,
      @Param("action") String action,
      @Param("aggregateId") String aggregateId,
      @Param("detail") String detail,
      @Param("now") LocalDateTime now);

  @Select("SELECT * FROM audit_event WHERE aggregate_id=#{id} ORDER BY created_at LIMIT 100")
  List<Map<String, Object>> audits(String id);

  @Select("SELECT * FROM app_user WHERE id=#{id}")
  User user(String id);

  @Insert("INSERT INTO app_user VALUES(#{id},#{passwordHash},#{role})")
  int insertUser(User row);

  @Select("SELECT DISTINCT session_id FROM booking_request WHERE status='ACCEPTED' LIMIT 100")
  List<String> pendingSessions();

  @Select("SELECT COUNT(*) FROM session_checker WHERE session_id=#{session} AND user_id=#{user}")
  int isChecker(@Param("session") String session, @Param("user") String user);

  @Select(
      "SELECT user_id FROM session_checker WHERE session_id=#{session} AND user_id=#{user} FOR"
          + " UPDATE")
  String currentChecker(@Param("session") String session, @Param("user") String user);

  @Insert(
      "INSERT INTO session_checker(session_id,user_id) VALUES(#{session},#{user}) ON DUPLICATE KEY"
          + " UPDATE user_id=VALUES(user_id)")
  int grantChecker(@Param("session") String session, @Param("user") String user);

  @Delete("DELETE FROM session_checker WHERE session_id=#{session} AND user_id=#{user}")
  int revokeChecker(@Param("session") String session, @Param("user") String user);
}
