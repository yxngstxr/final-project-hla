package kz.tickets.order;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class OrderService {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final SeatReservation seats;
    private final Outbox outbox;

    public OrderService(JdbcTemplate primaryJdbc, TransactionTemplate transaction, SeatReservation seats,
                        Outbox outbox) {
        this.jdbc = primaryJdbc;
        this.transaction = transaction;
        this.seats = seats;
        this.outbox = outbox;
    }

    /**
     * Step 1 of the saga. Seats, order and outbox event are committed together or not at all.
     * Repeating a request with the same Idempotency-Key returns the first order.
     */
    public Map<String, Object> create(OrderRequest request, String idempotencyKey) {
        Map<String, Object> existing = findByKey(request.showId(), idempotencyKey);
        if (existing != null) {
            return existing;
        }
        UUID id = UUID.randomUUID();
        String strategy = request.strategy() == null ? "atomic" : request.strategy();
        String paymentMethod = request.paymentMethod() == null ? "card" : request.paymentMethod();
        try {
            transaction.executeWithoutResult(status -> {
                long price = jdbc.queryForObject("SELECT price_cents FROM shows WHERE id = ?", Long.class,
                        request.showId());
                long amount = price * request.quantity();
                seats.reserve(strategy, request.showId(), request.quantity());
                jdbc.update("INSERT INTO orders (id, show_id, customer, quantity, amount_cents, status, idempotency_key) "
                                + "VALUES (?, ?, ?, ?, ?, 'PENDING', ?)",
                        id, request.showId(), request.customer(), request.quantity(), amount, idempotencyKey);
                outbox.add("CREATED", id, request.showId(), request.customer(), request.quantity(), amount,
                        paymentMethod, null);
            });
        } catch (DuplicateKeyException e) {
            // A concurrent request with the same key won; our transaction (seats included) was rolled back
            return findByKey(request.showId(), idempotencyKey);
        }
        return findByKey(request.showId(), idempotencyKey);
    }

    /**
     * Last step of the saga: confirm, or compensate by returning the seats.
     * "WHERE status = 'PENDING'" makes a redelivered payment event harmless.
     */
    public void applyPayment(UUID orderId, long showId, boolean success, String reason) {
        transaction.executeWithoutResult(status -> {
            List<Map<String, Object>> changed = jdbc.queryForList(
                    "UPDATE orders SET status = ?, cancel_reason = ? "
                            + "WHERE show_id = ? AND id = ? AND status = 'PENDING' "
                            + "RETURNING customer, quantity, amount_cents",
                    success ? "CONFIRMED" : "CANCELLED", reason, showId, orderId);
            if (changed.isEmpty()) {
                return;
            }
            Map<String, Object> order = changed.get(0);
            int quantity = (Integer) order.get("quantity");
            if (!success) {
                jdbc.update("UPDATE shows SET available = available + ?, version = version + 1 WHERE id = ?",
                        quantity, showId);
            }
            outbox.add(success ? "CONFIRMED" : "CANCELLED", orderId, showId, (String) order.get("customer"),
                    quantity, (Long) order.get("amount_cents"), "", reason);
        });
    }

    private Map<String, Object> findByKey(long showId, String idempotencyKey) {
        List<Map<String, Object>> found = jdbc.queryForList(
                "SELECT id, show_id, customer, quantity, amount_cents, status, cancel_reason, created_at "
                        + "FROM orders WHERE show_id = ? AND idempotency_key = ?",
                showId, idempotencyKey);
        return found.isEmpty() ? null : found.get(0);
    }
}
