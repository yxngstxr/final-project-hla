package kz.gym.booking;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import kz.gym.events.BookingEvent;
import kz.gym.events.BookingEventType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Publishes outbox rows to Kafka (at-least-once). A row is marked only after the broker acknowledged it;
 * if Kafka is down the transaction rolls back and the row is sent later.
 */
@Component
public class OutboxRelay {

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, Object> kafka;
    private final ObjectMapper json;

    public OutboxRelay(JdbcTemplate primaryJdbc, KafkaTemplate<String, Object> kafka, ObjectMapper json) {
        this.jdbc = primaryJdbc;
        this.kafka = kafka;
        this.json = json;
    }

    @Scheduled(fixedDelay = 200)
    @Transactional
    public void publish() throws JsonProcessingException, InterruptedException, ExecutionException, TimeoutException {
        // SKIP LOCKED: a second instance of this service takes other rows instead of waiting
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT id, msg_key, payload::text AS payload FROM outbox WHERE published_at IS NULL "
                        + "ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED");
        for (Map<String, Object> row : rows) {
            Outbox.Message m = json.readValue((String) row.get("payload"), Outbox.Message.class);
            BookingEvent event = BookingEvent.newBuilder()
                    .setEventId(m.eventId())
                    .setType(BookingEventType.valueOf(m.type()))
                    .setBookingId(m.bookingId())
                    .setClassId(m.classId())
                    .setMember(m.member())
                    .setSpots(m.spots())
                    .setAmountCents(m.amountCents())
                    .setPaymentMethod(m.paymentMethod())
                    .setReason(m.reason())
                    .setOccurredAt(Instant.ofEpochMilli(m.occurredAt()))
                    .build();
            // key = bookingId, so all events of one booking stay in one partition and keep their booking
            kafka.send("booking-events", (String) row.get("msg_key"), event).get(15, TimeUnit.SECONDS);
            jdbc.update("UPDATE outbox SET published_at = now() WHERE id = ?", row.get("id"));
        }
    }
}
