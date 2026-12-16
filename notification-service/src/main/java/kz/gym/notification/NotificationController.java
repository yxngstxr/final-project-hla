package kz.gym.notification;

import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@CrossOrigin(origins = {"http://localhost:8080", "http://127.0.0.1:8080"}) // the web page
public class NotificationController {

    private final JdbcTemplate jdbc;

    public NotificationController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/api/notifications")
    public List<Map<String, Object>> notifications(@RequestParam String member) {
        return jdbc.queryForList("SELECT booking_id, message, details::text AS details, created_at "
                + "FROM notifications WHERE member = ? ORDER BY created_at DESC LIMIT 50", member);
    }
}
