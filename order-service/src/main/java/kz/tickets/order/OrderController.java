package kz.tickets.order;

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
public class OrderController {

    public record ShowRequest(String name, int totalSeats, long priceCents) {
    }

    private final OrderService orders;
    private final JdbcTemplate primary;
    private final JdbcTemplate replica;

    public OrderController(OrderService orders, JdbcTemplate primaryJdbc,
                           @Qualifier("replicaJdbc") JdbcTemplate replicaJdbc) {
        this.orders = orders;
        this.primary = primaryJdbc;
        this.replica = replicaJdbc;
    }

    @PostMapping("/orders")
    @ResponseStatus(HttpStatus.ACCEPTED) // payment is still in progress
    public Map<String, Object> create(@RequestBody OrderRequest request,
                                      @RequestHeader(value = "Idempotency-Key", required = false) String key) {
        return orders.create(request, key == null ? UUID.randomUUID().toString() : key);
    }

    @GetMapping("/orders/{id}")
    public Map<String, Object> order(@PathVariable UUID id,
                                     @RequestParam(defaultValue = "eventual") String consistency) {
        // No show_id here, so PostgreSQL has to probe the index of every partition
        return db(consistency).queryForMap(
                "SELECT tableoid::regclass::text AS db_partition, id, show_id, customer, quantity, amount_cents, "
                        + "status, cancel_reason, created_at FROM orders WHERE id = ?", id);
    }

    @PostMapping("/shows")
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, Object> createShow(@RequestBody ShowRequest show) {
        return primary.queryForMap(
                "INSERT INTO shows (name, total_seats, available, price_cents) VALUES (?, ?, ?, ?) RETURNING *",
                show.name(), show.totalSeats(), show.totalSeats(), show.priceCents());
    }

    @GetMapping("/shows")
    public List<Map<String, Object>> shows(@RequestParam(defaultValue = "eventual") String consistency) {
        return db(consistency).queryForList("SELECT * FROM shows ORDER BY id");
    }

    /** Invariant check: seats taken from the show must equal seats held by live orders. */
    @GetMapping("/shows/{id}/integrity")
    public Map<String, Object> integrity(@PathVariable long id) {
        return primary.queryForMap("""
                SELECT s.total_seats,
                       s.available,
                       s.total_seats - s.available AS taken_from_show,
                       COALESCE(SUM(o.quantity) FILTER (WHERE o.status <> 'CANCELLED'), 0) AS held_by_orders,
                       s.total_seats - s.available
                           = COALESCE(SUM(o.quantity) FILTER (WHERE o.status <> 'CANCELLED'), 0) AS consistent
                FROM shows s LEFT JOIN orders o ON o.show_id = s.id
                WHERE s.id = ?
                GROUP BY s.id
                """, id);
    }

    /** Analytical query: join, aggregation and window function. */
    @GetMapping("/stats")
    public List<Map<String, Object>> stats() {
        return replica.queryForList("""
                SELECT s.name,
                       COUNT(o.id) FILTER (WHERE o.status = 'CONFIRMED') AS confirmed_orders,
                       COUNT(o.id) FILTER (WHERE o.status = 'CANCELLED') AS cancelled_orders,
                       COALESCE(SUM(o.amount_cents) FILTER (WHERE o.status = 'CONFIRMED'), 0) AS revenue_cents,
                       RANK() OVER (ORDER BY COALESCE(SUM(o.amount_cents) FILTER (WHERE o.status = 'CONFIRMED'), 0) DESC)
                           AS revenue_rank
                FROM shows s LEFT JOIN orders o ON o.show_id = s.id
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
