package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class SumAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                SumAccumulator,
                Tuple5<String, String, String, Double, Long>> {

    public SumAccumulator createAccumulator() {
        return new SumAccumulator();
    }

    public SumAccumulator merge(SumAccumulator a, SumAccumulator b) {
        a.count += b.count;
        a.sum += b.sum;
        return a;
    }

    public SumAccumulator add(
            Tuple5<String, String, String, Double, Long> value, SumAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;
        if (acc.count == 0L) {

            acc.s3 = value.f2;
        }
        acc.sum += (double) value.f3;
        acc.count++;

        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(SumAccumulator acc) {
        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();
        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = acc.sum;
        res.f4 = acc.count;

        return res;
    }
}
