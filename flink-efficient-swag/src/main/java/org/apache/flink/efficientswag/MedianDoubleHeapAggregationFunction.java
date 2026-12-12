package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class MedianDoubleHeapAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                MedianDoubleHeapAccumulator,
                Tuple5<String, String, String, Double, Long>> {

    public MedianDoubleHeapAccumulator createAccumulator() {
        return new MedianDoubleHeapAccumulator();
    }

    public MedianDoubleHeapAccumulator merge(
            MedianDoubleHeapAccumulator a, MedianDoubleHeapAccumulator b) {
        //		a.l += b.l;
        //		a.s += b.s;
        return a;
    }

    public MedianDoubleHeapAccumulator add(
            Tuple5<String, String, String, Double, Long> value, MedianDoubleHeapAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;
        if (acc.count == 0L) {

            acc.s3 = value.f2;
        }

        //		acc.l= value.f0;
        acc.median.insert(value.f3);
        acc.count++;
        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(MedianDoubleHeapAccumulator acc) {
        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();
        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = acc.median.median();
        res.f4 = acc.count;
        return res;
    }
}
