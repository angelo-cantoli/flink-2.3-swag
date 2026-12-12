/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.examples.windowing;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.efficientswag.Enumerators;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Parameterized benchmark job for comparing EfficientSWAG sliding window operators against
 * standard Apache Flink window aggregations on Flink 2.3.1.
 *
 * <p>Usage:
 * <pre>{@code
 * --input data.csv
 * --size 2500
 * --slide 500
 * --operator MEDIAN_DOUBLE_HEAP
 * --time-mode event
 * --parallelism 1
 * --print true
 * }</pre>
 *
 * <p>Supported {@code --operator} values:
 * {@code SUM}, {@code AVERAGE}, {@code STANDARD_DEVIATION}, {@code MEDIAN_DOUBLE_HEAP},
 * {@code MEDIAN_RED_BLACK}, {@code MEDIAN_SKIP_LIST}, {@code MEDIAN_VEB},
 * {@code FLINK_BASELINE_MEDIAN}, {@code FLINK_BASELINE_SUM}.
 */
public class SWAGBenchmarkJob {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);

        final String inputPath = params.get("input", "data.csv");
        final long sizeMs = params.getLong("size", 2500L);
        final long slideMs = params.getLong("slide", 500L);
        final String operatorName =
                params.get("operator", "MEDIAN_DOUBLE_HEAP").trim().toUpperCase(Locale.ROOT);
        final String timeMode = params.get("time-mode", "event").trim().toLowerCase(Locale.ROOT);
        final int parallelism = params.getInt("parallelism", 1);
        final boolean printResults = params.getBoolean("print", true);

        final boolean useProcessingTime = "processing".equals(timeMode);
        final Duration size = Duration.ofMillis(sizeMs);
        final Duration slide = Duration.ofMillis(slideMs);

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        FileSource<String> fileSource =
                FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(inputPath))
                        .build();

        DataStream<String> lines =
                env.fromSource(fileSource, WatermarkStrategy.noWatermarks(), "csv-source");

        DataStream<Tuple5<String, String, String, Double, Long>> parsed =
                lines.flatMap(new CsvToTuple5Parser());

        if (!useProcessingTime) {
            parsed =
                    parsed.assignTimestampsAndWatermarks(
                            WatermarkStrategy
                                    .<Tuple5<String, String, String, Double, Long>>
                                            forMonotonousTimestamps()
                                    .withTimestampAssigner(
                                            (element, recordTs) -> Long.parseLong(element.f2)));
        }

        KeyedStream<Tuple5<String, String, String, Double, Long>, String> keyed =
                parsed.keyBy(value -> value.f1);

        DataStream<Tuple5<String, String, String, Double, Long>> result;

        if ("FLINK_BASELINE_MEDIAN".equals(operatorName)) {
            result =
                    keyed.window(
                                    useProcessingTime
                                            ? SlidingProcessingTimeWindows.of(size, slide)
                                            : SlidingEventTimeWindows.of(size, slide))
                            .process(new BaselineMedianWindowFunction())
                            .name("flink-baseline-median");
        } else if ("FLINK_BASELINE_SUM".equals(operatorName)) {
            result =
                    keyed.window(
                                    useProcessingTime
                                            ? SlidingProcessingTimeWindows.of(size, slide)
                                            : SlidingEventTimeWindows.of(size, slide))
                            .sum(3)
                            .name("flink-baseline-sum");
        } else {
            Enumerators.Operator swagOp = Enumerators.Operator.valueOf(operatorName);
            result =
                    (useProcessingTime
                                    ? keyed.swagProcessingTimeWindow(size, slide, swagOp)
                                    : keyed.swagEventTimeWindow(size, slide, swagOp))
                            .sum(3)
                            .name("swag-" + operatorName.toLowerCase(Locale.ROOT));
        }

        if (printResults) {
            result.print();
        } else {
            result.sinkTo(new DiscardingSink<>());
        }

        long wallStartNs = System.nanoTime();
        JobExecutionResult execResult =
                env.execute("SWAGBenchmarkJob-" + operatorName + "-" + sizeMs + "ms-" + slideMs + "ms");
        long wallElapsedMs = (System.nanoTime() - wallStartNs) / 1_000_000L;

        System.out.printf(
                Locale.ROOT,
                "BENCHMARK_RESULT operator=%s time_mode=%s size_ms=%d slide_ms=%d parallelism=%d net_runtime_ms=%d wall_ms=%d%n",
                operatorName,
                timeMode,
                sizeMs,
                slideMs,
                parallelism,
                execResult.getNetRuntime(),
                wallElapsedMs);
    }

    /** Parses CSV lines of the form {@code timestamp,key,value} into {@code Tuple5}. */
    public static class CsvToTuple5Parser
            implements FlatMapFunction<String, Tuple5<String, String, String, Double, Long>> {

        private static final long serialVersionUID = 1L;

        @Override
        public void flatMap(
                String line, Collector<Tuple5<String, String, String, Double, Long>> out) {
            if (line == null) {
                return;
            }
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("*") || trimmed.startsWith("#")) {
                return;
            }
            String[] parts = trimmed.split(",");
            if (parts.length < 3) {
                return;
            }
            String tsStr = parts[0].trim();
            String key = parts[1].trim();
            if ("W".equals(key)) {
                return;
            }
            double val = Double.parseDouble(parts[2].trim());
            out.collect(new Tuple5<>(key, key, tsStr, val, 1L));
        }
    }

    /** Standard Flink baseline computing the exact median by collecting and sorting each window. */
    public static class BaselineMedianWindowFunction
            extends ProcessWindowFunction<
                    Tuple5<String, String, String, Double, Long>,
                    Tuple5<String, String, String, Double, Long>,
                    String,
                    TimeWindow> {

        private static final long serialVersionUID = 1L;

        @Override
        public void process(
                String key,
                Context context,
                Iterable<Tuple5<String, String, String, Double, Long>> elements,
                Collector<Tuple5<String, String, String, Double, Long>> out) {
            List<Double> values = new ArrayList<>();
            String firstTs = null;
            for (Tuple5<String, String, String, Double, Long> elem : elements) {
                if (firstTs == null) {
                    firstTs = elem.f2;
                }
                values.add(elem.f3);
            }
            if (values.isEmpty()) {
                return;
            }
            Collections.sort(values);
            int n = values.size();
            double median =
                    (n % 2 == 1)
                            ? values.get(n / 2)
                            : (values.get(n / 2 - 1) + values.get(n / 2)) / 2.0;
            out.collect(new Tuple5<>(key, key, firstTs, median, (long) n));
        }
    }
}
