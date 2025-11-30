package org.myorg.quickstart;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class Result1WindowProcessor extends ProcessWindowFunction<Long, Result1, String, TimeWindow> {

    @Override
    public void process(String key,
                        Context context,
                        Iterable<Long> elements,
                        Collector<Result1> out) {
        Long count = elements.iterator().next();
        long windowStart = context.window().getStart();
        long windowEnd = context.window().getEnd();

        out.collect(new Result1(key, windowStart, windowEnd, count));
    }
}