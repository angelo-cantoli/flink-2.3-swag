package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class VEBAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                VEBAccumulator,
                Tuple5<String, String, String, Double, Long>> {

    public VEBAccumulator createAccumulator() {
        return new VEBAccumulator();
    }

    public VEBAccumulator merge(VEBAccumulator a, VEBAccumulator b) {
        //		a.l += b.l;
        //		a.s += b.s;
        return a;
    }

    public VEBAccumulator add(
            Tuple5<String, String, String, Double, Long> value, VEBAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;
        if (acc.count == 0L) {

            acc.s3 = value.f2;
        }
        acc.median.insert((Math.toIntExact(Math.round((double) value.f3))), value);
        acc.count++;
        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(VEBAccumulator acc) {
        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();

        //		res=(Tuple5<String,String,String,Double,Long>)acc.median.getMedian();
        Tuple5<String, String, String, Double, Long> median =
                (Tuple5<String, String, String, Double, Long>) acc.median.getMedian();

        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = median.f3;
        res.f4 = acc.count;
        return res;
    }
}
