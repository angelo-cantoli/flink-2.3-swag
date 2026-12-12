package org.apache.flink.efficientswag;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple5;

public class MedianSkipListAggregationFunction
        implements AggregateFunction<
                Tuple5<String, String, String, Double, Long>,
                MedianSkipListAccumulator,
                Tuple5<String, String, String, Double, Long>> {
    public MedianSkipListAccumulator createAccumulator() {
        return new MedianSkipListAccumulator();
    }

    public MedianSkipListAccumulator merge(
            MedianSkipListAccumulator a, MedianSkipListAccumulator b) {
        //		a.l += b.l;
        //		a.s += b.s;

        return a;
    }

    public MedianSkipListAccumulator add(
            Tuple5<String, String, String, Double, Long> value, MedianSkipListAccumulator acc) {
        acc.s1 = value.f0;
        acc.s2 = value.f1;
        if (acc.count == 0L) {

            acc.s3 = value.f2;
        }
        acc.count++;
        acc.median_list.add(value);
        return acc;
    }

    public Tuple5<String, String, String, Double, Long> getResult(MedianSkipListAccumulator acc) {

        Tuple5<String, String, String, Double, Long> res = new Tuple5<>();
        //		res.f0=acc.s1;
        //		res.f1= acc.s2;
        //		res.f2=acc.s3;
        //		res.f4=acc.count;
        ////		res = acc.median_list.median();
        ////		int tree_size= acc.median_tree.size();
        ////		res.f2 =(double) acc.median_tree.exactKey( tree_size/2);
        Tuple5<String, String, String, Double, Long> median =
                (Tuple5<String, String, String, Double, Long>) acc.median_list.median();

        res.f0 = acc.s1;
        res.f1 = acc.s2;
        res.f2 = acc.s3;
        res.f3 = median.f3;
        res.f4 = acc.count;

        return res;
    }
}
