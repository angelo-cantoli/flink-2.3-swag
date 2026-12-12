package org.apache.flink.efficientswag;

public class VEBAccumulator<ACC> {
    String s1;
    String s2;
    String s3;
    long count = 0L;
    VEBTree median = VEBTree.createVEBTree(65536);
}
