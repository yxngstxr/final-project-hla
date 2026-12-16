package kz.gym.booking;

import java.util.UUID;
import kz.gym.events.PaymentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentListener.class);

    private final BookingService bookings;

    public PaymentListener(BookingService bookings) {
        this.bookings = bookings;
    }

    @KafkaListener(topics = "payment-events")
    public void onPayment(PaymentEvent event) {
        log.info("payment result booking={} success={}", event.getBookingId(), event.getSuccess());
        bookings.applyPayment(UUID.fromString(event.getBookingId()), event.getClassId(), event.getSuccess(),
                event.getReason());
    }
}
