package org.apache.flink.efficientswag;

public class MedianRedBlackAccumulator<ACC> {
    String s1;
    String s2;
    String s3;

    long count = 0L;
    IndexedTreeMap<Double, Object> median_tree = new IndexedTreeMap<Double, Object>();
}
