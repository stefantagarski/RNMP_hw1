package org.myorg.quickstart;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.flink.api.common.functions.AggregateFunction;

public class StatisticsAggregator implements AggregateFunction<SensorData, StatisticsAggregator.Accumulator, StatisticsAggregator.Accumulator> {

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Accumulator {
        private int minValue = Integer.MAX_VALUE;
        private int maxValue = Integer.MIN_VALUE;
        private long sum = 0L;
        private long count = 0L;
        private String key = "";
    }

    @Override
    public Accumulator createAccumulator() {
        return new Accumulator();
    }

    @Override
    public Accumulator add(SensorData value, Accumulator acc) {
        return new Accumulator(
                Math.min(acc.minValue, value.getValue()),
                Math.max(acc.maxValue, value.getValue()),
                acc.sum + value.getValue(),
                acc.count + 1,
                value.getKey()
        );
    }

    @Override
    public Accumulator getResult(Accumulator acc) {
        return acc;
    }

    @Override
    public Accumulator merge(Accumulator a, Accumulator b) {
        return new Accumulator(
                Math.min(a.minValue, b.minValue),
                Math.max(a.maxValue, b.maxValue),
                a.sum + b.sum,
                a.count + b.count,
                a.key
        );
    }
}