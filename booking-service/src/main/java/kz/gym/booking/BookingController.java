package kz.gym.booking;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** REST API (JSON). Reads use the replica unless ?consistency=strong is given. */
@RestController
@RequestMapping("/api")
public class BookingController {

    public record ClassRequest(String name, int capacity, long priceCents) {
    }

    private final BookingService bookings;
    private final JdbcTemplate primary;
    private final JdbcTemplate replica;

    public BookingController(BookingService bookings, JdbcTemplate primaryJdbc,
                           @Qualifier("replicaJdbc") JdbcTemplate replicaJdbc) {
        this.bookings = bookings;
        this.primary = primaryJdbc;
        this.replica = replicaJdbc;
    }

    @PostMapping("/bookings")
    @ResponseStatus(HttpStatus.ACCEPTED) // payment is still in progress
    public Map<String, Object> create(@RequestBody BookingRequest request,
                                      @RequestHeader(value = "Idempotency-Key", required = false) String key) {
        return bookings.create(request, key == null ? UUID.randomUUID().toString() : key);
    }

    /** Latest bookings for the web page. */
    @GetMapping("/bookings")
    public List<Map<String, Object>> latest() {
        return primary.queryForList(
                "SELECT b.tableoid::regclass::text AS db_partition, b.id, c.name AS class_name, b.member, b.spots, "
                        + "b.amount_cents, b.status, b.cancel_reason, b.created_at "
                        + "FROM bookings b JOIN classes c ON c.id = b.class_id ORDER BY b.created_at DESC LIMIT 12");
    }

    @GetMapping("/bookings/{id}")
    public Map<String, Object> booking(@PathVariable UUID id,
                                     @RequestParam(defaultValue = "eventual") String consistency) {
        // No class_id here, so PostgreSQL has to probe the index of every partition
        return db(consistency).queryForMap(
                "SELECT tableoid::regclass::text AS db_partition, id, class_id, member, spots, amount_cents, "
                        + "status, cancel_reason, created_at FROM bookings WHERE id = ?", id);
    }

    @PostMapping("/classes")
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, Object> createClass(@RequestBody ClassRequest request) {
        return primary.queryForMap(
                "INSERT INTO classes (name, capacity, available, price_cents) VALUES (?, ?, ?, ?) RETURNING *",
                request.name(), request.capacity(), request.capacity(), request.priceCents());
    }

    @GetMapping("/classes")
    public List<Map<String, Object>> classes(@RequestParam(defaultValue = "eventual") String consistency) {
        return db(consistency).queryForList("SELECT * FROM classes ORDER BY id");
    }

    /** Invariant check: spots taken from the class must equal spots held by live bookings. */
    @GetMapping("/classes/{id}/integrity")
    public Map<String, Object> integrity(@PathVariable long id) {
        return primary.queryForMap("""
                SELECT s.capacity,
                       s.available,
                       s.capacity - s.available AS taken_from_class,
                       COALESCE(SUM(o.spots) FILTER (WHERE o.status <> 'CANCELLED'), 0) AS held_by_bookings,
                       s.capacity - s.available
                           = COALESCE(SUM(o.spots) FILTER (WHERE o.status <> 'CANCELLED'), 0) AS consistent
                FROM classes s LEFT JOIN bookings o ON o.class_id = s.id
                WHERE s.id = ?
                GROUP BY s.id
                """, id);
    }

    /** Analytical query: join, aggregation and window function. */
    @GetMapping("/stats")
    public List<Map<String, Object>> stats() {
        return replica.queryForList("""
                SELECT s.name,
                       COUNT(o.id) FILTER (WHERE o.status = 'CONFIRMED') AS confirmed_bookings,
                       COUNT(o.id) FILTER (WHERE o.status = 'CANCELLED') AS cancelled_bookings,
                       COALESCE(SUM(o.amount_cents) FILTER (WHERE o.status = 'CONFIRMED'), 0) AS revenue_cents,
                       RANK() OVER (ORDER BY COALESCE(SUM(o.amount_cents) FILTER (WHERE o.status = 'CONFIRMED'), 0) DESC)
                           AS revenue_rank
                FROM classes s LEFT JOIN bookings o ON o.class_id = s.id
                GROUP BY s.id
                ORDER BY revenue_rank, s.id
                """);
    }

    @ExceptionHandler(EmptyResultDataAccessException.class)
    @ResponseStatus(value = HttpStatus.NOT_FOUND, reason = "not found")
    public void notFound() {
    }

    private JdbcTemplate db(String consistency) {
        return "strong".equals(consistency) ? primary : replica;
    }
}
