package kz.gym.booking;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

/** Four ways to take spots. All of them run inside the caller's transaction (READ COMMITTED). */
@Component
public class SpotReservation {

    private static final int OPTIMISTIC_RETRIES = 20;

    private final JdbcTemplate jdbc;

    public SpotReservation(JdbcTemplate primaryJdbc) {
        this.jdbc = primaryJdbc;
    }

    public void reserve(String strategy, long classId, int spots) {
        switch (strategy) {
            case "atomic" -> atomic(classId, spots);
            case "pessimistic" -> pessimistic(classId, spots);
            case "optimistic" -> optimistic(classId, spots);
            case "unsafe" -> unsafe(classId, spots);
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "unknown strategy " + strategy);
        }
    }

    /** Check and decrement in one statement: the row lock makes it safe. */
    private void atomic(long classId, int spots) {
        int updated = jdbc.update(
                "UPDATE classes SET available = available - ?, version = version + 1 WHERE id = ? AND available >= ?",
                spots, classId, spots);
        if (updated == 0) {
            throw soldOut();
        }
    }

    /** Lock the row first; other members of this class wait until commit. */
    private void pessimistic(long classId, int spots) {
        int available = jdbc.queryForObject("SELECT available FROM classes WHERE id = ? FOR UPDATE", Integer.class, classId);
        if (available < spots) {
            throw soldOut();
        }
        jdbc.update("UPDATE classes SET available = ?, version = version + 1 WHERE id = ?", available - spots, classId);
    }

    /** No lock: write only if nobody changed the row since we read it, otherwise retry. */
    private void optimistic(long classId, int spots) {
        for (int attempt = 0; attempt < OPTIMISTIC_RETRIES; attempt++) {
            var row = jdbc.queryForMap("SELECT available, version FROM classes WHERE id = ?", classId);
            int available = (Integer) row.get("available");
            if (available < spots) {
                throw soldOut();
            }
            int updated = jdbc.update(
                    "UPDATE classes SET available = ?, version = version + 1 WHERE id = ? AND version = ?",
                    available - spots, classId, row.get("version"));
            if (updated == 1) {
                return;
            }
        }
        throw new ResponseStatusException(HttpStatus.CONFLICT, "too much contention, try again");
    }

    /** DELIBERATELY WRONG read-modify-write, kept to demonstrate the lost update anomaly. */
    private void unsafe(long classId, int spots) {
        int available = jdbc.queryForObject("SELECT available FROM classes WHERE id = ?", Integer.class, classId);
        if (available < spots) {
            throw soldOut();
        }
        pause(); // widens the race window
        jdbc.update("UPDATE classes SET available = ? WHERE id = ?", available - spots, classId);
    }

    private static void pause() {
        try {
            Thread.sleep(50);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static ResponseStatusException soldOut() {
        return new ResponseStatusException(HttpStatus.CONFLICT, "not enough spots");
    }
}
