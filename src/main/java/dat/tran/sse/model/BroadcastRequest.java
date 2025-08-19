package dat.tran.sse.model;

import jakarta.validation.constraints.NotBlank;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class BroadcastRequest {
    @NotBlank(message = "Type is required")
    private String type;
    
    @NotBlank(message = "Message is required")
    private String message;
    
    private Object payload;
}