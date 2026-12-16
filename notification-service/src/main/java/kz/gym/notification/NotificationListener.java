package kz.gym.notification;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.util.UUID;
import kz.gym.events.BookingEvent;
import kz.gym.events.BookingEventType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Second, independent consumer group of booking-events. */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    public NotificationListener(JdbcTemplate jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    /** Deduplication record and notification are written in one transaction: the effect happens once. */
    @KafkaListener(topics = "booking-events")
    @Transactional
    public void onBooking(BookingEvent event) throws JsonProcessingException {
        if (event.getType() == BookingEventType.CREATED) {
            return;
        }
        int fresh = jdbc.update("INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING",
                event.getEventId());
        if (fresh == 0) {
            return;
        }
        String message = event.getType() == BookingEventType.CONFIRMED
                ? "Your " + event.getSpots() + " spot(s) are booked"
                : "Your booking was cancelled: " + event.getReason();
        String details = json.writeValueAsString(Map.of(
                "type", event.getType().name(),
                "classId", event.getClassId(),
                "spots", event.getSpots(),
                "amountCents", event.getAmountCents()));
        jdbc.update("INSERT INTO notifications (booking_id, member, message, details) VALUES (?, ?, ?, ?::jsonb)",
                UUID.fromString(event.getBookingId()), event.getMember(), message, details);
        log.info("notify {}: {}", event.getMember(), message);
    }
}
