package kz.tickets.order;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

/** Four ways to take seats. All of them run inside the caller's transaction (READ COMMITTED). */
@Component
public class SeatReservation {

    private static final int OPTIMISTIC_RETRIES = 20;

    private final JdbcTemplate jdbc;

    public SeatReservation(JdbcTemplate primaryJdbc) {
        this.jdbc = primaryJdbc;
    }

    public void reserve(String strategy, long showId, int quantity) {
        switch (strategy) {
            case "atomic" -> atomic(showId, quantity);
            case "pessimistic" -> pessimistic(showId, quantity);
            case "optimistic" -> optimistic(showId, quantity);
            case "unsafe" -> unsafe(showId, quantity);
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "unknown strategy " + strategy);
        }
    }

    /** Check and decrement in one statement: the row lock makes it safe. */
    private void atomic(long showId, int quantity) {
        int updated = jdbc.update(
                "UPDATE shows SET available = available - ?, version = version + 1 WHERE id = ? AND available >= ?",
                quantity, showId, quantity);
        if (updated == 0) {
            throw soldOut();
        }
    }

    /** Lock the row first; other buyers of this show wait until commit. */
    private void pessimistic(long showId, int quantity) {
        int available = jdbc.queryForObject("SELECT available FROM shows WHERE id = ? FOR UPDATE", Integer.class, showId);
        if (available < quantity) {
            throw soldOut();
        }
        jdbc.update("UPDATE shows SET available = ?, version = version + 1 WHERE id = ?", available - quantity, showId);
    }

    /** No lock: write only if nobody changed the row since we read it, otherwise retry. */
    private void optimistic(long showId, int quantity) {
        for (int attempt = 0; attempt < OPTIMISTIC_RETRIES; attempt++) {
            var row = jdbc.queryForMap("SELECT available, version FROM shows WHERE id = ?", showId);
            int available = (Integer) row.get("available");
            if (available < quantity) {
                throw soldOut();
            }
            int updated = jdbc.update(
                    "UPDATE shows SET available = ?, version = version + 1 WHERE id = ? AND version = ?",
                    available - quantity, showId, row.get("version"));
            if (updated == 1) {
                return;
            }
        }
        throw new ResponseStatusException(HttpStatus.CONFLICT, "too much contention, try again");
    }

    /** DELIBERATELY WRONG read-modify-write, kept to demonstrate the lost update anomaly. */
    private void unsafe(long showId, int quantity) {
        int available = jdbc.queryForObject("SELECT available FROM shows WHERE id = ?", Integer.class, showId);
        if (available < quantity) {
            throw soldOut();
        }
        pause(); // widens the race window
        jdbc.update("UPDATE shows SET available = ? WHERE id = ?", available - quantity, showId);
    }

    private static void pause() {
        try {
            Thread.sleep(50);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static ResponseStatusException soldOut() {
        return new ResponseStatusException(HttpStatus.CONFLICT, "not enough seats");
    }
}
