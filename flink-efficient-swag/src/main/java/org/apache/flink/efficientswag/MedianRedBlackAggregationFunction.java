package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class MedianRedBlackAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                MedianRedBlackAccumulator,
                Tuple5<String, String, String, Double, Long>> {
    public MedianRedBlackAccumulator createAccumulator() {
        return new MedianRedBlackAccumulator();
    }

    public MedianRedBlackAccumulator merge(
            MedianRedBlackAccumulator a, MedianRedBlackAccumulator b) {
        //		a.l += b.l;
        //		a.s += b.s;
        return a;
    }

    public MedianRedBlackAccumulator add(
            Tuple5<String, String, String, Double, Long> value, MedianRedBlackAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;
        if (acc.count == 0L) {

            acc.s3 = value.f2;
        }
        acc.count++;

        acc.median_tree.put(value.f3, value);
        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(MedianRedBlackAccumulator acc) {

        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();
        //		res.f0=acc.s1;
        //		res.f1= acc.s2;
        //		res.f2=acc.s3;
        int tree_size = acc.median_tree.size();
        res.f3 = (double) acc.median_tree.exactKey(tree_size / 2);

        Tuple5<String, String, String, Double, Long> median =
                (Tuple5<String, String, String, Double, Long>)
                        acc.median_tree.get(acc.median_tree.exactKey(tree_size / 2));

        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = median.f3;
        res.f4 = acc.count;
        return res;
    }
}
