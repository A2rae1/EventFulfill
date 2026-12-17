package cn.hm.event.messaging;

import cn.hm.event.domain.BookingService;
import cn.hm.event.domain.Rows.*;
import cn.hm.event.persistence.EventMapper;
import java.util.LinkedHashSet;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class EventConsumer {
    private final EventMapper db; private final BookingService booking;
    private final AllocationScheduler scheduler;
    @Value("${app.mq-skip-settled-booking-wakeup:false}")
    private boolean skipSettledBookingWakeup;
    public EventConsumer(EventMapper db,BookingService booking) { this(db,booking,null); }
    @org.springframework.beans.factory.annotation.Autowired
    public EventConsumer(EventMapper db,BookingService booking,AllocationScheduler scheduler) {
        this.db=db;this.booking=booking;this.scheduler=scheduler;
    }
    @Transactional(rollbackFor=Exception.class)
    public void consume(String eventId,String topic,String aggregate,String payload) throws Exception {
        // All business effects for a session follow its row lock. Receipt uniqueness also covers concurrent redelivery.
        if(db.received("rocketmq",eventId)>0) return;
        switch(topic) {
            case "BOOKING_ACCEPTED" -> {
                if (scheduler != null && scheduler.enabled()) {
                    scheduler.signal(payload);
                    break;
                }
                // Session continuations are always processed. Each skipped individual signal
                // still records its own receipt in this transaction.
                if (!skipSettledBookingWakeup || aggregate.equals(payload)
                    || !db.redundantBookingWakeup(aggregate, payload)) {
                    booking.allocate(payload);
                }
            }
            case "ORDER_DEADLINE" -> booking.expire(aggregate);
            default -> {
                if(topic.startsWith("ORDER_")||topic.equals("WAITLIST_JOINED"))
                    db.notify(BookingService.id(),payload,eventId,topic+":"+aggregate,booking.now());
            }
        }
        db.receipt("rocketmq",eventId,booking.now());
    }

    @Transactional(rollbackFor = Exception.class)
    public void consumeBookings(String sessionId, List<String> eventIds) {
        var pending = new LinkedHashSet<>(eventIds);
        if (pending.isEmpty()) {
            return;
        }
        pending.removeAll(db.receivedIds("rocketmq", List.copyOf(pending)));
        if (pending.isEmpty()) {
            return;
        }
        if (scheduler != null && scheduler.enabled()) scheduler.signal(sessionId);
        else booking.allocate(sessionId);
        if (db.receiptBatch("rocketmq", List.copyOf(pending), booking.now()) != pending.size()) {
            throw new IllegalStateException("Incomplete consumer receipt batch");
        }
    }
}
