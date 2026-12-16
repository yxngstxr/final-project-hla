package kz.gym.payment;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import kz.gym.events.BookingEvent;
import kz.gym.events.BookingEventType;
import kz.gym.events.PaymentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Simulated payment provider. Idempotent: a redelivered event never charges twice, it only republishes
 * the stored result. The offset is committed after the result is acknowledged by Kafka.
 */
@Component
public class BookingListener {

    private static final Logger log = LoggerFactory.getLogger(BookingListener.class);
    private static final long LIMIT_CENTS = 10_000_000;

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, Object> kafka;

    public BookingListener(JdbcTemplate jdbc, KafkaTemplate<String, Object> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    @KafkaListener(topics = "booking-events")
    public void onBooking(BookingEvent event, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition)
            throws Exception {
        if (event.getType() != BookingEventType.CREATED) {
            return;
        }
        log.info("booking={} partition={} method={}", event.getBookingId(), partition, event.getPaymentMethod());
        if ("poison".equals(event.getPaymentMethod())) {
            throw new IllegalArgumentException("unprocessable payment method");
        }

        String reason = null;
        if ("decline".equals(event.getPaymentMethod())) {
            reason = "card declined";
        } else if (event.getAmountCents() > LIMIT_CENTS) {
            reason = "amount over limit";
        }
        UUID bookingId = UUID.fromString(event.getBookingId());
        int inserted = jdbc.update("INSERT INTO payments (booking_id, amount_cents, status, reason) "
                        + "VALUES (?, ?, ?, ?) ON CONFLICT (booking_id) DO NOTHING",
                bookingId, event.getAmountCents(), reason == null ? "COMPLETED" : "FAILED", reason);
        if (inserted == 0) {
            log.info("duplicate event for booking={}, not charging again", bookingId);
        }
        Map<String, Object> payment =
                jdbc.queryForMap("SELECT status, reason FROM payments WHERE booking_id = ?", bookingId);

        PaymentEvent result = PaymentEvent.newBuilder()
                .setEventId("payment-" + bookingId)
                .setBookingId(event.getBookingId())
                .setClassId(event.getClassId())
                .setSuccess("COMPLETED".equals(payment.get("status")))
                .setReason((String) payment.get("reason"))
                .setOccurredAt(Instant.now())
                .build();
        kafka.send("payment-events", event.getBookingId(), result).get(15, TimeUnit.SECONDS);
    }
}
