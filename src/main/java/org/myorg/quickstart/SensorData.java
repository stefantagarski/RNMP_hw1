package org.myorg.quickstart;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class SensorData {
    @JsonProperty("key")
    private String key;

    @JsonProperty("value")
    private int value;

    @JsonProperty("timestamp")
    private long timestamp;
}