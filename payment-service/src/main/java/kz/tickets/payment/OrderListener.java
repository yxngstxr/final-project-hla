package kz.tickets.payment;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import kz.tickets.events.OrderEvent;
import kz.tickets.events.OrderEventType;
import kz.tickets.events.PaymentEvent;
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
public class OrderListener {

    private static final Logger log = LoggerFactory.getLogger(OrderListener.class);
    private static final long LIMIT_CENTS = 10_000_000;

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, Object> kafka;

    public OrderListener(JdbcTemplate jdbc, KafkaTemplate<String, Object> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    @KafkaListener(topics = "order-events")
    public void onOrder(OrderEvent event, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition)
            throws Exception {
        if (event.getType() != OrderEventType.CREATED) {
            return;
        }
        log.info("order={} partition={} method={}", event.getOrderId(), partition, event.getPaymentMethod());
        if ("poison".equals(event.getPaymentMethod())) {
            throw new IllegalArgumentException("unprocessable payment method");
        }

        String reason = null;
        if ("decline".equals(event.getPaymentMethod())) {
            reason = "card declined";
        } else if (event.getAmountCents() > LIMIT_CENTS) {
            reason = "amount over limit";
        }
        UUID orderId = UUID.fromString(event.getOrderId());
        int inserted = jdbc.update("INSERT INTO payments (order_id, amount_cents, status, reason) "
                        + "VALUES (?, ?, ?, ?) ON CONFLICT (order_id) DO NOTHING",
                orderId, event.getAmountCents(), reason == null ? "COMPLETED" : "FAILED", reason);
        if (inserted == 0) {
            log.info("duplicate event for order={}, not charging again", orderId);
        }
        Map<String, Object> payment =
                jdbc.queryForMap("SELECT status, reason FROM payments WHERE order_id = ?", orderId);

        PaymentEvent result = PaymentEvent.newBuilder()
                .setEventId("payment-" + orderId)
                .setOrderId(event.getOrderId())
                .setShowId(event.getShowId())
                .setSuccess("COMPLETED".equals(payment.get("status")))
                .setReason((String) payment.get("reason"))
                .setOccurredAt(Instant.now())
                .build();
        kafka.send("payment-events", event.getOrderId(), result).get(15, TimeUnit.SECONDS);
    }
}
