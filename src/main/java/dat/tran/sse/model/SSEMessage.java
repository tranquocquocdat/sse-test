package dat.tran.sse.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonInclude(JsonInclude.Include.NON_NULL)
public class SSEMessage {
    private String id;
    private String type;
    private String content;
    
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime timestamp;
    
    private Object payload;
    
    public static SSEMessage createMessage(String content) {
        return SSEMessage.builder()
                .id(UUID.randomUUID().toString())
                .type("message")
                .content(content)
                .timestamp(LocalDateTime.now())
                .build();
    }
    
    public static SSEMessage createWithPayload(String type, String content, Object payload) {
        return SSEMessage.builder()
                .id(UUID.randomUUID().toString())
                .type(type)
                .content(content)
                .payload(payload)
                .timestamp(LocalDateTime.now())
                .build();
    }
}