package org.apache.flink.efficientswag;

public class SumAccumulator<ACC> {
    long count = 0l;
    double sum;
    String s1;
    String s2;
    String s3;
    //	long l;

    public void add(long value) {
        sum += value;
    }

    public double getSum() {
        return sum;
    }

    public void clear() {
        sum = 0;
    }
}
