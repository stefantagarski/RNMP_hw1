package org.myorg.quickstart;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class Result2WindowProcessor extends ProcessWindowFunction<StatisticsAggregator.Accumulator, Result2, String, TimeWindow> {

    @Override
    public void process(String key,
                        Context context,
                        Iterable<StatisticsAggregator.Accumulator> elements,
                        Collector<Result2> out) {
        StatisticsAggregator.Accumulator stats = elements.iterator().next();

        double average = stats.getCount() > 0 ? (double) stats.getSum() / stats.getCount() : 0.0;

        out.collect(new Result2(
                key,
                context.window().getStart(),
                context.window().getEnd(),
                stats.getMinValue(),
                stats.getCount(),
                average,
                stats.getMaxValue()
        ));
    }
}