package cn.hm.event.domain;

import cn.hm.event.domain.Rows.*;
import cn.hm.event.persistence.EventMapper;
import io.opentelemetry.context.Context;
import java.time.*;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Business transitions lock session -> request/order -> ticket. Submission first reserves its unique
 * idempotency row, before the session lock. Plain reads may only locate an
 * immutable session/order identity. After the session lock, decisions and responses use current
 * reads, even if a caller established an RR snapshot.
 */
@Service
public class BookingService {
  private final int allocationBatchSize;
  private final EventMapper db;
  private final Clock clock;
  private final TransactionRetrier transactions;

  @org.springframework.beans.factory.annotation.Autowired
  public BookingService(EventMapper db, Clock clock, TransactionRetrier transactions,
                        @Value("${app.booking-allocation-batch-size:32}") int allocationBatchSize) {
    this.db = db;
    this.clock = clock;
    this.transactions = transactions;
    this.allocationBatchSize = Math.max(1, Math.min(128, allocationBatchSize));
  }

  public BookingService(EventMapper db, Clock clock, TransactionRetrier transactions) {
    this(db, clock, transactions, 32);
  }

  public LocalDateTime now() {
    return LocalDateTime.ofInstant(clock.instant(), ZoneOffset.UTC);
  }

  public static String id() {
    return UUID.randomUUID().toString();
  }

  private Session locked(String id) {
    Session s = db.lockSession(id);
    if (s == null) throw DomainException.missing();
    return s;
  }

  private void owns(String owner, String actor) {
    if (!owner.equals(actor)) throw DomainException.forbidden();
  }

  private void event(String topic, String aggregate, String payload) {
    db.outbox(id(), topic, aggregate, payload, now());
  }

  private void audit(String actor, String action, String aggregate, String detail) {
    db.audit(id(), actor, action, aggregate, detail, now());
  }

  @Transactional
  public Activity createActivity(String actor, String title, String description) {
    Activity a =
        new Activity(
            id(), actor, cleanTitle(title), Objects.requireNonNullElse(description, ""), now());
    db.insertActivity(a);
    audit(actor, "ACTIVITY_CREATED", a.id(), a.title());
    return a;
  }

  private String cleanTitle(String title) {
    if (title == null || title.isBlank() || title.strip().length() > 120)
      throw new DomainException(400, "INVALID_TITLE", "标题长度须为1–120");
    return title.strip();
  }

  @Transactional
  public Session createSession(
      String actor, String activityId, String title, int capacity, int price, int seconds) {
    Activity a = db.activity(activityId);
    if (a == null) throw DomainException.missing();
    owns(a.ownerId(), actor);
    if (capacity < 1 || capacity > 100000 || price < 0 || seconds < 1 || seconds > 86400)
      throw new DomainException(400, "INVALID_SESSION", "容量、价格或确认期限不合法");
    Session s =
        new Session(
            id(), activityId, actor, cleanTitle(title), capacity, 0, price, seconds, false, 0);
    db.insertSession(s);
    audit(actor, "SESSION_CREATED", s.id(), "capacity=" + capacity);
    return db.session(s.id());
  }

  @Transactional
  public Session publish(String actor, String sessionId) {
    Session s = locked(sessionId);
    owns(s.ownerId(), actor);
    db.publish(sessionId);
    audit(actor, "SESSION_PUBLISHED", sessionId, s.title());
    return db.session(sessionId);
  }

  /** Request acceptance is durable, not a promise that a place was allocated. */
  public Booking submit(String user, String sessionId, String key) {
    checkBookingKey(key);
    return transactions.execute(()->submitOnce(user,sessionId,key));
  }

  public Booking findSubmitted(String user, String sessionId, String key) {
    checkBookingKey(key);
    Booking existing = db.submittedBooking(user, key);
    if (existing != null && !sessionId.equals(existing.sessionId()))
      throw DomainException.conflict("同一幂等键不可用于不同场次");
    return existing;
  }

  private static void checkBookingKey(String key) {
    if (key == null || key.isBlank() || key.length() > 100)
      throw new DomainException(400, "IDEMPOTENCY_KEY", "需要1–100字符的幂等键");
  }

  private Map<String, Object> reserveBooking(String user, String sessionId, String key) {
    // Reserve an actual unique row before acquiring aggregate locks: no missing-key locking read.
    db.reserveBookingKey(user,key,sessionId);
    var reservation=db.bookingKey(user,key);
    if (!sessionId.equals(reservation.get("session_id")))
      throw DomainException.conflict("同一幂等键不可用于不同场次");
    return reservation;
  }

  private Booking submitOnce(String user,String sessionId,String key) {
    var reservation = reserveBooking(user, sessionId, key);
    // A bound key only needs the current request state; replay does not alter capacity.
    if (reservation.get("request_id") instanceof String previous) return db.currentRequest(previous);
    return acceptBooking(user, key, locked(sessionId));
  }

  record BookingIntent(String user, String key) {}

  List<Booking> submitBatch(String sessionId, List<BookingIntent> intents, List<Context> contexts) {
    intents.forEach(intent -> checkBookingKey(intent.key()));
    return transactions.execute(() -> {
      var reservations = new HashMap<BookingIntent, Map<String, Object>>();
      // Keep the same lock order as a single submission: keys before session.
      for (var intent : intents.stream().distinct()
          .sorted(Comparator.comparing(BookingIntent::user).thenComparing(BookingIntent::key)).toList()) {
        reservations.put(intent, reserveBooking(intent.user(), sessionId, intent.key()));
      }
      boolean hasNewKey = reservations.values().stream().anyMatch(row -> row.get("request_id") == null);
      Session session = hasNewKey ? locked(sessionId) : null;
      var results = new ArrayList<Booking>(intents.size());
      var handled = new HashMap<BookingIntent, Booking>();
      for (int index = 0; index < intents.size(); index++) {
        var intent = intents.get(index);
        var original = handled.get(intent);
        if (original == null) {
          if (reservations.get(intent).get("request_id") instanceof String previous) {
            original = db.currentRequest(previous);
          } else {
            try (var ignored = contexts.get(index).makeCurrent()) {
              original = acceptBooking(intent.user(), intent.key(), session);
            }
          }
          handled.put(intent, original);
        }
        results.add(original);
      }
      return results;
    });
  }

  private Booking acceptBooking(String user, String key, Session session) {
    if (!session.published()) throw DomainException.conflict("场次尚未发布");
    String sessionId = session.id();
    Booking active = db.currentActive(sessionId, user);
    if (active != null) {
      db.bindBookingKey(user,key,active.id());
      return active;
    }
    Booking b = new Booking(0, id(), sessionId, user, key, "ACCEPTED", null, now());
    db.insertRequest(b);
    db.claim(sessionId, user, b.id());
    db.bindBookingKey(user,key,b.id());
    event("BOOKING_ACCEPTED", b.id(), sessionId);
    audit(user, "BOOKING_ACCEPTED", b.id(), sessionId);
    return db.currentRequest(b.id());
  }

  @Transactional
  public void allocate(String sessionId) {
    if (allocateBatch(sessionId)) event("BOOKING_ACCEPTED", sessionId, sessionId);
  }

  @Transactional
  public boolean allocateScheduled(String sessionId) {
    return allocateBatch(sessionId);
  }

  private boolean allocateBatch(String sessionId) {
    Session session = locked(sessionId);
    int available = promote(session);
    // One lookahead row signals continuation without rereading and locking another batch.
    List<Booking> pending = db.pendingBatch(sessionId, allocationBatchSize + 1);
    boolean waitingWithCapacity = available > 0 && db.firstWait(sessionId) != null;
    var wait = new ArrayList<WaitlistInsert>();
    for (Booking b : pending.subList(0, Math.min(pending.size(), allocationBatchSize))) {
      if (available > 0 && !waitingWithCapacity) {
        takeSeat(sessionId);
        hold(b, "DIRECT", session);
        available--;
      }
      else {
        wait.add(new WaitlistInsert(id(), b.seq(), b.id(), sessionId, b.userId(), id()));
      }
    }
    if (!wait.isEmpty() &&
        (db.insertWaitBatch(wait) != wait.size() ||
         db.markWaitBatch(wait) != wait.size() ||
         db.enqueueWaitBatch(wait, now(), TraceContext.parent()) != wait.size())) {
      throw new IllegalStateException("Incomplete waitlist batch");
    }
    return pending.size() > allocationBatchSize || waitingWithCapacity;
  }

  private void hold(Booking b, String kind, Session session) {
    Order o =
        new Order(
            id(),
            b.id(),
            b.sessionId(),
            b.userId(),
            "HELD",
            kind,
            session.priceCents(),
            now().plusSeconds(session.holdSeconds()),
            0);
    db.insertOrder(o);
    db.allocation(o.id(), o.sessionId());
    db.requestState(b.id(), "HELD", o.id());
    event("ORDER_HELD", o.id(), b.userId());
    // Publish promptly; the broker timer uses the immutable order deadline.
    db.outbox(id(), "ORDER_DEADLINE", o.id(), b.userId(), now());
    audit("system", "ORDER_HELD", o.id(), kind);
  }

  private int promote(Session session) {
    int available = session.capacity() - session.used();
    for (int processed = 0; processed < allocationBatchSize && available > 0; processed++) {
      WaitEntry w = db.firstWait(session.id());
      if (w == null) break;
      takeSeat(session.id());
      db.waitState(w.requestId(), "OFFERED");
      hold(db.currentRequest(w.requestId()), "WAITLIST_OFFER", session);
      available--;
    }
    return available;
  }

  private void takeSeat(String sessionId) {
    if (db.take(sessionId) != 1)
      throw new IllegalStateException("Locked session has no available place: " + sessionId);
  }

  private Order lockOrder(String id) {
    Order o = db.order(id);
    if (o == null) throw DomainException.missing();
    locked(o.sessionId());
    return db.currentOrder(id);
  }

  @Transactional
  public Order confirm(String user, String orderId) {
    Order o = lockOrder(orderId);
    owns(o.userId(), user);
    if (o.priceCents() > 0) throw DomainException.conflict("付费订单须通过模拟支付回调确认");
    if (o.status().equals("CONFIRMED")) return o;
    if (!o.status().equals("HELD")) throw DomainException.conflict("订单不可确认");
    if (!o.expiresAt().isAfter(now())) {
      expireLocked(o);
      return db.currentOrder(orderId);
    }
    confirmLocked(o);
    return db.currentOrder(orderId);
  }

  private void confirmLocked(Order o) {
    if (db.orderState(o.id(), "HELD", "CONFIRMED") != 1
        || db.allocationState(o.id(), "HELD", "CONFIRMED") != 1)
      throw DomainException.conflict("确认状态竞争");
    db.requestState(o.requestId(), "CONFIRMED", o.id());
    db.waitState(o.requestId(), "CONFIRMED");
    db.insertTicket(new Ticket(id(), o.id(), o.userId(), id() + id(), "ISSUED", null));
    event("ORDER_CONFIRMED", o.id(), o.userId());
    audit(o.userId(), "ORDER_CONFIRMED", o.id(), "ticket issued");
  }

  @Transactional
  public Booking cancelRequest(String user, String requestId) {
    Booking b = db.request(requestId);
    if (b == null) throw DomainException.missing();
    locked(b.sessionId());
    b = db.currentRequest(requestId);
    owns(b.userId(), user);
    if (b.orderId() != null) {
      cancelLocked(db.currentOrder(b.orderId()), user);
      return db.currentRequest(requestId);
    }
    if (b.status().equals("CANCELLED") || b.status().equals("EXPIRED")) return b;
    if (!Set.of("ACCEPTED", "WAITING").contains(b.status()))
      throw DomainException.conflict("请求不可取消");
    db.requestState(b.id(), "CANCELLED", null);
    db.waitState(b.id(), "CANCELLED");
    db.unclaim(b.id());
    audit(user, "REQUEST_CANCELLED", b.id(), b.status());
    return db.currentRequest(requestId);
  }

  @Transactional
  public Order cancelOrder(String user, String orderId) {
    Order o = lockOrder(orderId);
    owns(o.userId(), user);
    cancelLocked(o, user);
    return db.currentOrder(orderId);
  }

  private void cancelLocked(Order o, String user) {
    if (Set.of("CANCELLED", "EXPIRED", "REFUNDED").contains(o.status())) return;
    Ticket t = db.currentTicketByOrder(o.id());
    if (t != null && t.status().equals("CHECKED_IN")) throw DomainException.conflict("已入场票据不可取消");
    if (!Set.of("HELD", "CONFIRMED").contains(o.status())) throw DomainException.conflict("订单不可取消");
    String next = o.status().equals("CONFIRMED") && o.priceCents() > 0 ? "REFUNDED" : "CANCELLED";
    if (db.orderState(o.id(), o.status(), next) != 1) throw DomainException.conflict("取消状态竞争");
    if (t != null && db.ticketState(t.id(), "ISSUED", "INVALID", null) != 1)
      throw DomainException.conflict("票据状态已改变，不能取消");
    releaseAllocation(o, o.status());
    db.requestState(o.requestId(), next, o.id());
    db.waitState(o.requestId(), "CANCELLED");
    db.unclaim(o.requestId());
    event(next.equals("REFUNDED") ? "MOCK_REFUND_REQUESTED" : "ORDER_CANCELLED", o.id(), user);
    audit(user, "ORDER_" + next, o.id(), "simulation only");
    promote(locked(o.sessionId()));
  }

  private void releaseAllocation(Order o, String expected) {
    if (db.allocationState(o.id(), expected, "RELEASED") != 1 || db.release(o.sessionId()) != 1)
      throw new IllegalStateException("Allocation invariant violated: " + o.id());
  }

  @Transactional
  public void expire(String orderId) {
    Order o = lockOrder(orderId);
    if (o.status().equals("HELD") && !o.expiresAt().isAfter(now())) expireLocked(o);
  }

  private void expireLocked(Order o) {
    if (db.orderState(o.id(), "HELD", "EXPIRED") != 1) return;
    releaseAllocation(o, "HELD");
    db.requestState(o.requestId(), "EXPIRED", o.id());
    db.waitState(o.requestId(), "EXPIRED");
    db.unclaim(o.requestId());
    event("ORDER_EXPIRED", o.id(), o.userId());
    audit("system", "ORDER_EXPIRED", o.id(), "deadline passed");
    promote(locked(o.sessionId()));
  }

  /**
   * Idempotency covers event identity AND payload; a late success is compensated, never reclaims a
   * place.
   */
  @Transactional
  public Map<String, Object> payment(String eventId, String orderId, int amount) {
    Map<String, Object> snapshot = db.payment(eventId);
    // Recorded payment events are immutable. Only an exact replay can bypass the session lock.
    if (snapshot != null && matchesPaymentOrder(snapshot, orderId) && paymentAmount(snapshot) == amount)
      return snapshot;
    Order o = lockOrder(orderId);
    Map<String, Object> prior = db.currentPayment(eventId);
    if (prior != null) {
      if (!matchesPaymentOrder(prior, orderId))
        throw DomainException.conflict("回调编号已用于其他订单");
      if (paymentAmount(prior) != amount) throw DomainException.conflict("回调金额不一致");
      return prior;
    }
    if (o.priceCents() <= 0 || amount != o.priceCents())
      throw DomainException.conflict("支付金额与订单不一致");
    String outcome;
    if (o.status().equals("HELD") && o.expiresAt().isAfter(now())) {
      confirmLocked(o);
      outcome = "APPLIED";
    } else if (o.status().equals("CONFIRMED")) {
      outcome = "DUPLICATE_PAYMENT_REFUND";
      event("MOCK_REFUND_REQUESTED", o.id(), eventId);
    } else {
      if (o.status().equals("HELD")) expireLocked(o);
      outcome = "LATE_PAYMENT_REFUND";
      event("MOCK_REFUND_REQUESTED", o.id(), eventId);
    }
    db.insertPayment(eventId, orderId, outcome, amount, now());
    audit("mock-gateway", "PAYMENT_" + outcome, orderId, eventId);
    return db.currentPayment(eventId);
  }

  private static boolean matchesPaymentOrder(Map<String, Object> payment, String orderId) {
    return Objects.equals(payment.get("order_id"), orderId)
        || Objects.equals(payment.get("ORDER_ID"), orderId);
  }

  private static int paymentAmount(Map<String, Object> payment) {
    Object value = payment.containsKey("amount_cents")
        ? payment.get("amount_cents") : payment.get("AMOUNT_CENTS");
    return ((Number) value).intValue();
  }

  @Transactional
  public Ticket checkIn(String organizer, String token) {
    Ticket t = db.ticketByToken(token);
    if (t == null) throw DomainException.missing();
    Order o = lockOrder(t.orderId());
    if (!locked(o.sessionId()).ownerId().equals(organizer)
        && db.currentChecker(o.sessionId(), organizer) == null) throw DomainException.forbidden();
    t = db.currentTicketByToken(token);
    if (!o.status().equals("CONFIRMED")
        || db.ticketState(t.id(), "ISSUED", "CHECKED_IN", now()) != 1)
      throw DomainException.conflict("票据无效或已核验");
    audit(organizer, "CHECKED_IN", o.id(), t.id());
    return db.currentTicketByOrder(o.id());
  }

  public Booking request(String user, String id) {
    Booking b = db.request(id);
    if (b == null) throw DomainException.missing();
    owns(b.userId(), user);
    return b;
  }

  public Order order(String user, String id) {
    Order o = db.order(id);
    if (o == null) throw DomainException.missing();
    owns(o.userId(), user);
    return o;
  }

  public Ticket ticket(String user, String orderId) {
    order(user, orderId);
    Ticket t = db.ticketByOrder(orderId);
    if (t == null) throw DomainException.missing();
    return t;
  }

  @Transactional
  public void checker(String owner, String sessionId, String userId, boolean grant) {
    Session s = locked(sessionId);
    owns(s.ownerId(), owner);
    User u = db.user(userId);
    if (u == null || !u.role().equals("CHECKER"))
      throw new DomainException(400, "INVALID_CHECKER", "该账号不是核验人员");
    if (grant) db.grantChecker(sessionId, userId);
    else db.revokeChecker(sessionId, userId);
    audit(owner, grant ? "CHECKER_GRANTED" : "CHECKER_REVOKED", sessionId, userId);
  }
}
