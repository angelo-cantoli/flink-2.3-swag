/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.api.windowing.assigners;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.efficientswag.Enumerators;
import org.apache.flink.streaming.api.windowing.triggers.EventTimeTrigger;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A {@link WindowAssigner} that windows elements into sliding event-time windows using an
 * EfficientSWAG incremental aggregation operator.
 */
@PublicEvolving
public class EfficientSWAGSlidingEventTimeWindows extends WindowAssigner<Object, TimeWindow> {
    private static final long serialVersionUID = 1L;

    public static final int MAX_WINDOW_NUM = 10000000;

    private final long size;

    private final long slide;

    private final long offset;

    public final Enumerators.Operator operation_type;

    protected EfficientSWAGSlidingEventTimeWindows(
            long size, long slide, long offset, Enumerators.Operator operation) {
        if (Math.abs(offset) >= slide || size <= 0) {
            throw new IllegalArgumentException(
                    "EfficientSWAGSlidingEventTimeWindows parameters must satisfy "
                            + "abs(offset) < slide and size > 0");
        }
        if (size / slide > MAX_WINDOW_NUM) {
            throw new IllegalArgumentException(
                    String.format(
                            "EfficientSWAGSlidingEventTimeWindows parameters must satisfy size / slide <= %d",
                            MAX_WINDOW_NUM));
        }

        this.size = size;
        this.slide = slide;
        this.offset = offset;
        this.operation_type = checkNotNull(operation);
    }

    @Override
    public Collection<TimeWindow> assignWindows(
            Object element, long timestamp, WindowAssignerContext context) {
        if (timestamp > Long.MIN_VALUE) {
            List<TimeWindow> windows = new ArrayList<>((int) (size / slide));
            long lastStart = TimeWindow.getWindowStartWithOffset(timestamp, offset, slide);
            for (long start = lastStart; start > timestamp - size; start -= slide) {
                windows.add(new TimeWindow(start, start + size));
            }
            return windows;
        } else {
            throw new RuntimeException(
                    "Record has Long.MIN_VALUE timestamp (= no timestamp marker). "
                            + "Did you forget to call 'DataStream.assignTimestampsAndWatermarks(...)'?");
        }
    }

    public long getSize() {
        return size;
    }

    public long getSlide() {
        return slide;
    }

    public Enumerators.Operator getOperationType() {
        return operation_type;
    }

    @Override
    public Trigger<Object, TimeWindow> getDefaultTrigger() {
        return EventTimeTrigger.create();
    }

    @Override
    public String toString() {
        return "EfficientSWAGSlidingEventTimeWindows("
                + size
                + ", "
                + slide
                + ", "
                + operation_type
                + ")";
    }

    public static EfficientSWAGSlidingEventTimeWindows of(
            Duration size, Duration slide, Enumerators.Operator operation) {
        return new EfficientSWAGSlidingEventTimeWindows(
                size.toMillis(), slide.toMillis(), 0, operation);
    }

    public static EfficientSWAGSlidingEventTimeWindows of(
            Duration size, Duration slide, Duration offset, Enumerators.Operator operation) {
        return new EfficientSWAGSlidingEventTimeWindows(
                size.toMillis(), slide.toMillis(), offset.toMillis(), operation);
    }

    @Override
    public TypeSerializer<TimeWindow> getWindowSerializer(ExecutionConfig executionConfig) {
        return new TimeWindow.Serializer();
    }

    @Override
    public boolean isEventTime() {
        return true;
    }
}
