package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class STDAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                STDAccumulator,
                Tuple5<String, String, String, Double, Long>> {

    public STDAccumulator createAccumulator() {
        return new STDAccumulator();
    }

    public STDAccumulator merge(STDAccumulator a, STDAccumulator b) {
        a.count += b.count;
        a.sum += b.sum;
        a.sum_x2 += b.sum_x2;

        a.std =
                Math.sqrt(
                        (a.sum_x2 / (double) a.count)
                                - (a.sum / (double) a.count) * (a.sum / (double) a.count));

        return a;
    }

    public STDAccumulator add(
            Tuple5<String, String, String, Double, Long> value, STDAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;
        if (acc.count == 0L) {

            acc.s3 = value.f2;
        }
        acc.sum += (double) value.f3;
        acc.count++;
        acc.sum_x2 += value.f3 * value.f3;

        acc.std =
                Math.sqrt(
                        (acc.sum_x2 / (double) acc.count)
                                - (acc.sum / (double) acc.count) * (acc.sum / (double) acc.count));

        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(STDAccumulator acc) {
        //		return acc.sum / (double) acc.count;
        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();
        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = acc.std;
        res.f4 = acc.count;

        return res;
    }
}
