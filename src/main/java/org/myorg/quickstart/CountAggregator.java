package org.myorg.quickstart;

import org.apache.flink.api.common.functions.AggregateFunction;

public class CountAggregator implements AggregateFunction<SensorData, Long, Long> {

    @Override
    public Long createAccumulator() {
        return 0L;
    }

    @Override
    public Long add(SensorData value, Long accumulator) {
        return accumulator + 1;
    }

    @Override
    public Long getResult(Long accumulator) {
        return accumulator;
    }

    @Override
    public Long merge(Long a, Long b) {
        return a + b;
    }
}