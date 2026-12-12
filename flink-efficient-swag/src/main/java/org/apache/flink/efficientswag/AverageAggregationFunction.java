package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class AverageAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                AverageAccumulator,
                Tuple5<String, String, String, Double, Long>> {

    public AverageAccumulator createAccumulator() {
        return new AverageAccumulator();
    }

    public AverageAccumulator merge(AverageAccumulator a, AverageAccumulator b) {
        a.count += b.count;
        a.sum += b.sum;
        return a;
    }

    public AverageAccumulator add(
            Tuple5<String, String, String, Double, Long> value, AverageAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;

        if (acc.count == 0) {
            acc.s3 = value.f2;
        }

        //		acc.l= value.f0;
        acc.sum += (double) value.f3;
        acc.count++;

        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(AverageAccumulator acc) {
        //		return acc.sum / (double) acc.count;
        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();
        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = acc.sum / (double) acc.count;
        res.f4 = acc.count;

        return res;
    }
}
