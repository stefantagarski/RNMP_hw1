package org.myorg.quickstart;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Result2 {
    @JsonProperty("key")
    private String key;

    @JsonProperty("window_start")
    private long windowStart;

    @JsonProperty("window_end")
    private long windowEnd;

    @JsonProperty("min_value")
    private int minValue;

    @JsonProperty("count")
    private long count;

    @JsonProperty("average")
    private double average;

    @JsonProperty("max_value")
    private int maxValue;
}
