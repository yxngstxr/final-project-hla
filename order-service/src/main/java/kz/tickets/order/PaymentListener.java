package kz.tickets.order;

import java.util.UUID;
import kz.tickets.events.PaymentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentListener.class);

    private final OrderService orders;

    public PaymentListener(OrderService orders) {
        this.orders = orders;
    }

    @KafkaListener(topics = "payment-events")
    public void onPayment(PaymentEvent event) {
        log.info("payment result order={} success={}", event.getOrderId(), event.getSuccess());
        orders.applyPayment(UUID.fromString(event.getOrderId()), event.getShowId(), event.getSuccess(),
                event.getReason());
    }
}
