package org.apache.flink.efficientswag;

public class MedianDoubleHeapAccumulator<ACC> {
    String s1;
    String s2;
    String s3;
    //	long l;
    MedianHeap median = new MedianHeap();
    Long count = 0L;
}
