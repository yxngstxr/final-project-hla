package kz.tickets.notification;

import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class NotificationController {

    private final JdbcTemplate jdbc;

    public NotificationController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/api/notifications")
    public List<Map<String, Object>> notifications(@RequestParam String customer) {
        return jdbc.queryForList("SELECT order_id, message, details::text AS details, created_at "
                + "FROM notifications WHERE customer = ? ORDER BY created_at DESC LIMIT 50", customer);
    }
}
