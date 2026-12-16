package kz.gym.booking;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class BookingService {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final SpotReservation spots;
    private final Outbox outbox;

    public BookingService(JdbcTemplate primaryJdbc, TransactionTemplate transaction, SpotReservation spots,
                        Outbox outbox) {
        this.jdbc = primaryJdbc;
        this.transaction = transaction;
        this.spots = spots;
        this.outbox = outbox;
    }

    /**
     * Step 1 of the saga. Spots, booking and outbox event are committed together or not at all.
     * Repeating a request with the same Idempotency-Key returns the first booking.
     */
    public Map<String, Object> create(BookingRequest request, String idempotencyKey) {
        Map<String, Object> existing = findByKey(request.classId(), idempotencyKey);
        if (existing != null) {
            return existing;
        }
        UUID id = UUID.randomUUID();
        String strategy = request.strategy() == null ? "atomic" : request.strategy();
        String paymentMethod = request.paymentMethod() == null ? "card" : request.paymentMethod();
        try {
            transaction.executeWithoutResult(status -> {
                long price = jdbc.queryForObject("SELECT price_cents FROM classes WHERE id = ?", Long.class,
                        request.classId());
                long amount = price * request.spots();
                spots.reserve(strategy, request.classId(), request.spots());
                jdbc.update("INSERT INTO bookings (id, class_id, member, spots, amount_cents, status, idempotency_key) "
                                + "VALUES (?, ?, ?, ?, ?, 'PENDING', ?)",
                        id, request.classId(), request.member(), request.spots(), amount, idempotencyKey);
                outbox.add("CREATED", id, request.classId(), request.member(), request.spots(), amount,
                        paymentMethod, null);
            });
        } catch (DuplicateKeyException e) {
            // A concurrent request with the same key won; our transaction (spots included) was rolled back
            return findByKey(request.classId(), idempotencyKey);
        }
        return findByKey(request.classId(), idempotencyKey);
    }

    /**
     * Last step of the saga: confirm, or compensate by returning the spots.
     * "WHERE status = 'PENDING'" makes a redelivered payment event harmless.
     */
    public void applyPayment(UUID bookingId, long classId, boolean success, String reason) {
        transaction.executeWithoutResult(status -> {
            List<Map<String, Object>> changed = jdbc.queryForList(
                    "UPDATE bookings SET status = ?, cancel_reason = ? "
                            + "WHERE class_id = ? AND id = ? AND status = 'PENDING' "
                            + "RETURNING member, spots, amount_cents",
                    success ? "CONFIRMED" : "CANCELLED", reason, classId, bookingId);
            if (changed.isEmpty()) {
                return;
            }
            Map<String, Object> booking = changed.get(0);
            int spots = (Integer) booking.get("spots");
            if (!success) {
                jdbc.update("UPDATE classes SET available = available + ?, version = version + 1 WHERE id = ?",
                        spots, classId);
            }
            outbox.add(success ? "CONFIRMED" : "CANCELLED", bookingId, classId, (String) booking.get("member"),
                    spots, (Long) booking.get("amount_cents"), "", reason);
        });
    }

    private Map<String, Object> findByKey(long classId, String idempotencyKey) {
        List<Map<String, Object>> found = jdbc.queryForList(
                "SELECT id, class_id, member, spots, amount_cents, status, cancel_reason, created_at "
                        + "FROM bookings WHERE class_id = ? AND idempotency_key = ?",
                classId, idempotencyKey);
        return found.isEmpty() ? null : found.get(0);
    }
}
