package kz.tickets.notification;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.util.UUID;
import kz.tickets.events.OrderEvent;
import kz.tickets.events.OrderEventType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Second, independent consumer group of order-events. */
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
    @KafkaListener(topics = "order-events")
    @Transactional
    public void onOrder(OrderEvent event) throws JsonProcessingException {
        if (event.getType() == OrderEventType.CREATED) {
            return;
        }
        int fresh = jdbc.update("INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING",
                event.getEventId());
        if (fresh == 0) {
            return;
        }
        String message = event.getType() == OrderEventType.CONFIRMED
                ? "Your " + event.getQuantity() + " ticket(s) are confirmed"
                : "Your order was cancelled: " + event.getReason();
        String details = json.writeValueAsString(Map.of(
                "type", event.getType().name(),
                "showId", event.getShowId(),
                "quantity", event.getQuantity(),
                "amountCents", event.getAmountCents()));
        jdbc.update("INSERT INTO notifications (order_id, customer, message, details) VALUES (?, ?, ?, ?::jsonb)",
                UUID.fromString(event.getOrderId()), event.getCustomer(), message, details);
        log.info("notify {}: {}", event.getCustomer(), message);
    }
}
