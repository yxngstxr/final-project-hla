package kz.gym.booking;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Data for the monitoring part of the web page. Every check fails on its own, the rest still answers. */
@RestController
public class MonitorController implements DisposableBean {

    private interface Check {
        Object run() throws Exception;
    }

    private final JdbcTemplate primary;
    private final JdbcTemplate replica;
    private final AdminClient kafka;

    public MonitorController(JdbcTemplate primaryJdbc, @Qualifier("replicaJdbc") JdbcTemplate replicaJdbc,
                             KafkaAdmin admin) {
        this.primary = primaryJdbc;
        this.replica = replicaJdbc;
        Map<String, Object> config = new HashMap<>(admin.getConfigurationProperties());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2000);
        this.kafka = AdminClient.create(config);
    }

    @GetMapping("/api/status")
    public Map<String, Object> status() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("primary", check(() -> primary.queryForObject("SELECT 1", Integer.class)));
        // Orders the replica has not received or applied yet show up as a difference in row counts
        status.put("replica", check(() -> {
            long onPrimary = primary.queryForObject("SELECT count(*) FROM bookings", Long.class);
            long onReplica = replica.queryForObject("SELECT count(*) FROM bookings", Long.class);
            return Math.max(0, onPrimary - onReplica);
        }));
        status.put("brokers", check(() -> kafka.describeCluster().nodes().get(3, TimeUnit.SECONDS).size()));
        status.put("underReplicated", check(() -> kafka.describeTopics(List.of("booking-events", "payment-events"))
                .allTopicNames().get(3, TimeUnit.SECONDS).values().stream()
                .flatMap(topic -> topic.partitions().stream())
                .filter(p -> p.isr().size() < p.replicas().size())
                .count()));
        status.put("consumers", check(() -> kafka
                .describeConsumerGroups(List.of("payment-service", "notification-service", "booking-service"))
                .all().get(3, TimeUnit.SECONDS).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().members().size()))));
        status.put("outboxPending", check(() -> primary.queryForObject(
                "SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class)));
        status.put("deadLetters", check(() -> {
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            for (int partition = 0; partition < 6; partition++) {
                request.put(new TopicPartition("booking-events.DLT", partition), OffsetSpec.latest());
            }
            return kafka.listOffsets(request).all().get(3, TimeUnit.SECONDS).values().stream()
                    .mapToLong(info -> info.offset())
                    .sum();
        }));
        status.put("partitions", check(() -> primary.queryForList(
                "SELECT tableoid::regclass::text AS name, count(*) AS rows FROM bookings GROUP BY 1 ORDER BY 1")));
        return status;
    }

    @Override
    public void destroy() {
        kafka.close();
    }

    private static Map<String, Object> check(Check check) {
        Map<String, Object> result = new HashMap<>();
        try {
            result.put("value", check.run());
            result.put("ok", true);
        } catch (Exception e) {
            result.put("ok", false);
        }
        return result;
    }
}
