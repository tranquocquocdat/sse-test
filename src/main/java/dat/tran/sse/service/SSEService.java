package dat.tran.sse.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dat.tran.sse.model.SSEMessage;
import dat.tran.sse.model.UserActivity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Service
@Slf4j
@RequiredArgsConstructor
public class SSEService {
    
    private final ObjectMapper objectMapper;
    private final Map<String, SseEmitter> clients = new ConcurrentHashMap<>();
    private final Map<String, Set<String>> userSessions = new ConcurrentHashMap<>();

    public SseEmitter createConnection(String clientId, String userId) {
        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        
        emitter.onCompletion(() -> {
            log.info("SSE connection completed for client: {}", clientId);
            removeClient(clientId, userId);
        });
        
        emitter.onTimeout(() -> {
            log.warn("SSE connection timeout for client: {}", clientId);
            removeClient(clientId, userId);
        });
        
        emitter.onError((error) -> {
            log.error("SSE connection error for client: {}", clientId, error);
            removeClient(clientId, userId);
        });

        clients.put(clientId, emitter);
        addUserSession(userId, clientId);
        
        // Send connection confirmation
        sendToClient(clientId, SSEMessage.builder()
                .type("connection")
                .content("Connected successfully")
                .timestamp(LocalDateTime.now())
                .build());

        return emitter;
    }

    public void broadcastToAll(SSEMessage message) {
        log.info("Broadcasting message to {} clients", clients.size());
        clients.forEach((clientId, emitter) -> sendToClient(clientId, message));
    }

    public void sendToUser(String userId, SSEMessage message) {
        Set<String> sessions = userSessions.get(userId);
        if (sessions != null) {
            sessions.forEach(clientId -> sendToClient(clientId, message));
        }
    }

    public void sendToClient(String clientId, Object data) {
        SseEmitter emitter = clients.get(clientId);
        if (emitter != null) {
            try {
                String jsonData = objectMapper.writeValueAsString(data);
                emitter.send(SseEmitter.event()
                        .id(UUID.randomUUID().toString())
                        .name("message")
                        .data(jsonData));
            } catch (IOException e) {
                log.error("Error sending SSE data to client {}: {}", clientId, e.getMessage());
                removeClient(clientId, null);
            } catch (Exception e) {
                log.error("Error serializing SSE data for client {}: {}", clientId, e.getMessage());
            }
        }
    }

    public Flux<UserActivity> getUserActivityStream(String userId) {
        return Flux.interval(Duration.ofSeconds(3))
                .map(sequence -> UserActivity.builder()
                        .userId(userId)
                        .action("ACTION_" + sequence)
                        .resource("resource_" + (sequence % 5))
                        .timestamp(LocalDateTime.now())
                        .details(Map.of("sequence", sequence, "random", Math.random()))
                        .build());
    }

    private void removeClient(String clientId, String userId) {
        clients.remove(clientId);
        if (userId != null) {
            removeUserSession(userId, clientId);
        }
    }

    private void addUserSession(String userId, String clientId) {
        userSessions.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet()).add(clientId);
    }

    private void removeUserSession(String userId, String clientId) {
        Set<String> sessions = userSessions.get(userId);
        if (sessions != null) {
            sessions.remove(clientId);
            if (sessions.isEmpty()) {
                userSessions.remove(userId);
            }
        }
    }

    public int getActiveConnectionsCount() {
        return clients.size();
    }

    public Set<String> getConnectedUsers() {
        return userSessions.keySet();
    }
}