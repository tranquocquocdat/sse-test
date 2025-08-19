package dat.tran.sse.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import dat.tran.sse.model.BroadcastRequest;
import dat.tran.sse.model.NotificationData;
import dat.tran.sse.model.SSEMessage;
import dat.tran.sse.service.SSEService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import jakarta.validation.Valid;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/sse")
//@CrossOrigin(origins = "*", allowedHeaders = "*", methods = {RequestMethod.GET, RequestMethod.POST, RequestMethod.OPTIONS})
@Slf4j
@RequiredArgsConstructor
public class SSEController {

    private final ObjectMapper objectMapper;
    private final SSEService sseService;

    @GetMapping(value = "/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    @CrossOrigin(origins = "*")
    public Flux<ServerSentEvent<String>> streamEvents() {
        log.info("New client connecting to events stream");

        return Flux.interval(Duration.ofSeconds(2))
                .doOnSubscribe(subscription -> log.info("Client subscribed to events stream"))
                .map(sequence -> {
                    SSEMessage message = SSEMessage.createMessage("Hello from server #" + sequence);
                    log.debug("Sending message: {}", message);
                    return createServerSentEvent("message", message);
                })
                .doOnCancel(() -> log.info("Client disconnected from events stream"))
                .doOnError(error -> log.error("Error in events stream: {}", error.getMessage()))
                .onErrorResume(error -> {
                    log.error("Error in events stream, terminating: {}", error.getMessage());
                    return Flux.empty();
                });
    }

    @GetMapping(value = "/notifications", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
//    @CrossOrigin(origins = "*")
    public Flux<ServerSentEvent<String>> streamNotifications() {
        log.info("New client connecting to notifications stream");

        return Flux.interval(Duration.ofSeconds(5))
                .doOnSubscribe(subscription -> log.info("Client subscribed to notifications stream"))
                .map(sequence -> {
                    NotificationData notification = NotificationData.builder()
                            .id(sequence)
                            .title("System Notification")
                            .message("New notification #" + sequence)
                            .priority(sequence % 3 == 0 ? "high" : "normal")
                            .createdAt(LocalDateTime.now())
                            .metadata(Map.of(
                                    "source", "system",
                                    "category", "info",
                                    "sequence", sequence
                            ))
                            .build();

                    log.debug("Sending notification: {}", notification);
                    return createServerSentEvent("notification", notification);
                })
                .doOnCancel(() -> log.info("Client disconnected from notifications stream"))
                .doOnError(error -> log.error("Error in notifications stream: {}", error.getMessage()));
    }

    @GetMapping(value = "/user-activity/{userId}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
//    @CrossOrigin(origins = "*")
    public Flux<ServerSentEvent<String>> streamUserActivity(@PathVariable String userId) {
        log.info("New client connecting to user activity stream for user: {}", userId);

        return sseService.getUserActivityStream(userId)
                .doOnSubscribe(subscription -> log.info("Client subscribed to user activity stream for: {}", userId))
                .map(activity -> {
                    log.debug("Sending user activity: {}", activity);
                    return createServerSentEvent("user-activity", activity);
                })
                .doOnCancel(() -> log.info("User {} disconnected from activity stream", userId))
                .doOnError(error -> log.error("Error in user activity stream for {}: {}", userId, error.getMessage()));
    }

    @PostMapping("/broadcast")
//    @CrossOrigin(origins = "*")
    public ResponseEntity<Map<String, String>> broadcastMessage(@RequestBody @Valid BroadcastRequest request) {
        try {
            log.info("Broadcasting message: type={}, message={}", request.getType(), request.getMessage());

            SSEMessage message = SSEMessage.builder()
                    .type(request.getType())
                    .content(request.getMessage())
                    .payload(request.getPayload())
                    .timestamp(LocalDateTime.now())
                    .build();

            sseService.broadcastToAll(message);

            return ResponseEntity.ok(Map.of(
                    "status", "success",
                    "message", "Broadcast sent successfully"
            ));
        } catch (Exception e) {
            log.error("Error broadcasting message: {}", e.getMessage(), e);
            return ResponseEntity.internalServerError().body(Map.of(
                    "status", "error",
                    "message", "Failed to broadcast message: " + e.getMessage()
            ));
        }
    }

    @GetMapping("/stats")
    @CrossOrigin(origins = "*")
    public ResponseEntity<Map<String, Object>> getStats() {
        try {
            Map<String, Object> stats = Map.of(
                    "active_connections", sseService.getActiveConnectionsCount(),
                    "connected_users", sseService.getConnectedUsers(),
                    "timestamp", LocalDateTime.now()
            );

            log.debug("Stats requested: {}", stats);
            return ResponseEntity.ok(stats);
        } catch (Exception e) {
            log.error("Error getting stats: {}", e.getMessage(), e);
            return ResponseEntity.internalServerError().body(Map.of(
                    "error", "Failed to get stats"
            ));
        }
    }

    // Health check endpoint
    @GetMapping("/health")
//    @CrossOrigin(origins = "*")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "timestamp", LocalDateTime.now().toString()
        ));
    }

    private ServerSentEvent<String> createServerSentEvent(String eventType, Object data) {
        try {
            String jsonData = objectMapper.writeValueAsString(data);
            return ServerSentEvent.<String>builder()
                    .id(UUID.randomUUID().toString())
                    .event(eventType)
                    .data(jsonData)
                    .build();
        } catch (Exception e) {
            log.error("Error serializing SSE data: {}", e.getMessage(), e);
            return ServerSentEvent.<String>builder()
                    .event("error")
                    .data("{\"error\":\"Serialization failed\"}")
                    .build();
        }
    }
}