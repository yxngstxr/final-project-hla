package kz.tickets.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Stores an event next to the business data, in the same local transaction. */
@Component
public class Outbox {

    /** JSON form of OrderEvent as kept in the outbox table. */
    public record Message(String eventId, String type, String orderId, long showId, String customer, int quantity,
                          long amountCents, String paymentMethod, String reason, long occurredAt) {
    }

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    public Outbox(JdbcTemplate primaryJdbc, ObjectMapper json) {
        this.jdbc = primaryJdbc;
        this.json = json;
    }

    public void add(String type, UUID orderId, long showId, String customer, int quantity, long amountCents,
                    String paymentMethod, String reason) {
        Message message = new Message(UUID.randomUUID().toString(), type, orderId.toString(), showId, customer,
                quantity, amountCents, paymentMethod, reason, System.currentTimeMillis());
        try {
            jdbc.update("INSERT INTO outbox (msg_key, payload) VALUES (?, ?::jsonb)",
                    orderId.toString(), json.writeValueAsString(message));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
