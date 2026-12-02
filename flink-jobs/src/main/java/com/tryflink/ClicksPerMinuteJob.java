package com.tryflink;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.metrics.Counter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.triggers.EventTimeTrigger;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

public final class ClicksPerMinuteJob {
    private static final String SOURCE_DDL =
            "CREATE TABLE youtube_inbound_stream ("
            + "videoid STRING, `timestamp` STRING, run_id STRING, generated_ms BIGINT, event_id BIGINT, "
            + "click_time AS %s, "
            + "WATERMARK FOR click_time AS click_time - INTERVAL '10' SECOND"
            + ") WITH ("
            + "'connector' = 'kafka', 'topic' = 'youtube-clicks', "
            + "'properties.bootstrap.servers' = 'kafka:9092', "
            + "'properties.group.id' = 'flink-analysis-group', 'properties.enable.auto.commit' = 'true', "
            + "'scan.startup.mode' = 'earliest-offset', 'format' = 'json')";

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);
        StreamTableEnvironment tables = StreamTableEnvironment.create(env);
        tables.getConfig().setLocalTimeZone(java.time.ZoneId.of("UTC"));
        String runId = args.length == 0 ? "" : args[0];
        if (!runId.isEmpty() && !runId.matches("[0-9]+")) {
            throw new IllegalArgumentException("Expected a numeric simulator run ID");
        }
        String eventTime = "TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd HH:mm:ss')";
        if (!runId.isEmpty()) {
            // Replaying an older run on the same topic must not advance this run's watermark.
            eventTime = "CASE WHEN run_id = '" + runId + "' THEN " + eventTime + " END";
        }
        tables.executeSql(String.format(SOURCE_DDL, eventTime));
        Table clicks = tables.sqlQuery("SELECT videoid, click_time, run_id, generated_ms, event_id "
                + "FROM youtube_inbound_stream WHERE click_time IS NOT NULL");
        // toDataStream propagates the SQL rowtime column and its watermarks.
        DataStream<Row> input = tables.toDataStream(clicks);
        OutputTag<Row> late = new OutputTag<>("late-clicks", input.getType());
        var windows = input
                .keyBy(new VideoKey())
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .trigger(new CountingTrigger())
                .sideOutputLateData(late)
                .aggregate(new ClickCount(), new EmitWindow())
                .name("Clicks per video per minute");
        var drops = windows.getSideOutput(late).map(row -> {
            long minute = Math.floorDiv(eventTime(row), 60000L) * 60000L;
            return result("late", run(row), (String) row.getField(0), minute).put("fingerprint", fingerprint(row)).toString();
        }).returns(String.class).name("Account for late drops");
        windows.union(drops).addSink(new FakeDBSink("fake-db", 9000, runId))
                .name("FakeDB").setParallelism(1);
        env.execute("clicks-per-minute");
    }

    private static String run(Row row) {
        return row.getField(2) == null ? "" : (String) row.getField(2);
    }

    private static long fingerprint(Row row) {
        if (row.getField(4) == null) return 0;
        int id = ((Number) row.getField(4)).intValue();
        id = (id ^ (id >>> 16)) * 0x85ebca6b;
        id = (id ^ (id >>> 13)) * 0xc2b2ae35;
        return Integer.toUnsignedLong(id ^ (id >>> 16));
    }

    private static long eventTime(Row row) {
        return ((LocalDateTime) row.getField(1)).toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    private static class VideoKey implements KeySelector<Row, Tuple2<String, String>> {
        public Tuple2<String, String> getKey(Row row) {
            return Tuple2.of(run(row), (String) row.getField(0));
        }
    }

    private static ObjectNode result(String kind, String run, String video, long minute) {
        return JsonNodeFactory.instance.objectNode().put("kind", kind).put("run_id", run)
                .put("videoid", video).put("window_ms", minute)
                .put("window_start", java.time.Instant.ofEpochMilli(minute).toString());
    }

    // Same firing policy as Flink's event-time trigger. A flag per key/window
    // distinguishes the first click from later arrivals without storing clicks.
    private static class CountingTrigger extends Trigger<Row, TimeWindow> {
        private final EventTimeTrigger delegate = EventTimeTrigger.create();
        private final ValueStateDescriptor<String> seen = new ValueStateDescriptor<>("counted-window", String.class);
        private transient Counter active;
        private transient Counter accepted;
        private transient String attempt;

        public TriggerResult onElement(Row row, long timestamp, TimeWindow window, TriggerContext ctx) throws Exception {
            if (active == null) {
                active = ctx.getMetricGroup().counter("activeVideoWindows");
                accepted = ctx.getMetricGroup().counter("lateAccepted");
                attempt = java.util.UUID.randomUUID().toString();
            }
            ValueState<String> marker = ctx.getPartitionedState(seen);
            if (!attempt.equals(marker.value())) {
                marker.update(attempt);
                active.inc();
            }
            if (timestamp <= ctx.getCurrentWatermark()) {
                accepted.inc();
            }
            return delegate.onElement(row, timestamp, window, ctx);
        }

        public TriggerResult onEventTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
            return delegate.onEventTime(time, window, ctx);
        }

        public TriggerResult onProcessingTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
            return delegate.onProcessingTime(time, window, ctx);
        }

        public void clear(TimeWindow window, TriggerContext ctx) throws Exception {
            ValueState<String> marker = ctx.getPartitionedState(seen);
            if (attempt != null && attempt.equals(marker.value())) active.dec();
            marker.clear();
            delegate.clear(window, ctx);
        }
    }

    public static class Counts {
        public long clicks;
        public long oldestGenerated = Long.MAX_VALUE;
        public long latestEvent = Long.MIN_VALUE;
        public long fingerprint;
    }

    private static class ClickCount implements AggregateFunction<Row, Counts, Counts> {
        @Override
        public Counts createAccumulator() {
            return new Counts();
        }

        @Override
        public Counts add(Row row, Counts counts) {
            counts.clicks++;
            if (row.getField(3) != null) {
                counts.oldestGenerated = Math.min(counts.oldestGenerated, (long) row.getField(3));
            }
            counts.latestEvent = Math.max(counts.latestEvent, eventTime(row));
            counts.fingerprint = (counts.fingerprint + fingerprint(row)) & 0xffffffffL;
            return counts;
        }

        @Override
        public Counts getResult(Counts counts) {
            return counts;
        }

        @Override
        public Counts merge(Counts a, Counts b) {
            a.clicks += b.clicks;
            a.oldestGenerated = Math.min(a.oldestGenerated, b.oldestGenerated);
            a.latestEvent = Math.max(a.latestEvent, b.latestEvent);
            a.fingerprint = (a.fingerprint + b.fingerprint) & 0xffffffffL;
            return a;
        }
    }

    private static class EmitWindow extends ProcessWindowFunction<Counts, String, Tuple2<String, String>, TimeWindow> {
        private transient Counter emittedClicks;

        @Override
        public void open(Configuration config) {
            emittedClicks = getRuntimeContext().getMetricGroup().counter("clicksInFiredWindows");
        }

        @Override
        public void process(Tuple2<String, String> key, Context ctx, Iterable<Counts> values, Collector<String> out) {
            Counts counts = values.iterator().next();
            var record = result("window", key.f0, key.f1, ctx.window().getStart())
                    .put("click_count", counts.clicks).put("last_event_ms", counts.latestEvent)
                    .put("fired_ms", ctx.currentProcessingTime()).put("fingerprint", counts.fingerprint);
            if (counts.oldestGenerated != Long.MAX_VALUE) {
                record.put("generated_ms", counts.oldestGenerated);
            }
            emittedClicks.inc(counts.clicks);
            out.collect(record.toString());
        }
    }

    private static final class FakeDBSink extends RichSinkFunction<String> {
        private final String host;
        private final int port;
        private final String runId;
        private transient Socket socket;
        private transient BufferedWriter writer;
        private transient BufferedReader reader;

        private FakeDBSink(String host, int port, String runId) {
            this.runId = runId;
            this.host = host;
            this.port = port;
        }

        @Override
        public void open(Configuration parameters) throws IOException {
            socket = new Socket(host, port);
            writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
            reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            send(JsonNodeFactory.instance.objectNode().put("begin_run", runId).toString());
        }

        @Override
        public void invoke(String value) throws Exception {
            send(value);
        }

        @Override
        public void writeWatermark(Watermark mark) throws Exception {
            send(JsonNodeFactory.instance.objectNode().put("watermark", mark.getTimestamp()).toString());
        }

        private void send(String value) throws IOException {
            writer.write(value);
            writer.newLine();
            writer.flush();
            String response = reader.readLine();
            if (!"OK".equals(response)) {
                throw new IOException("FakeDB returned an invalid acknowledgement: " + response);
            }
        }

        @Override
        public void close() throws IOException {
            if (socket != null) {
                socket.close();
            }
        }
    }
}
