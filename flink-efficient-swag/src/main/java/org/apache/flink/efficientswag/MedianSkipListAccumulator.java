package org.apache.flink.efficientswag;

public class MedianSkipListAccumulator<ACC> {

    String s1;
    String s2;
    String s3;

    Long count = 0L;
    MedianIndexedSkipList median_list = new MedianIndexedSkipList();
}
