/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.sql.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import java.util.zip.CRC32C;
import jdk.jfr.Configuration;
import jdk.jfr.Event;
import jdk.jfr.Name;
import jdk.jfr.Recording;
import org.apache.ignite.Ignite;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.TestWrappers;
import org.apache.ignite.internal.app.IgniteImpl;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.parquet.ParquetColumn;
import org.apache.ignite.internal.parquet.ParquetRows;
import org.apache.ignite.internal.sql.BaseSqlIntegrationTest;
import org.apache.ignite.internal.table.InternalTable;
import org.apache.ignite.internal.table.partition.HashPartition;
import org.apache.ignite.sql.ColumnType;
import org.apache.ignite.sql.ResultSet;
import org.apache.ignite.sql.SqlRow;
import org.apache.ignite.sql.Statement;
import org.apache.ignite.table.KeyValueView;
import org.apache.ignite.table.Table;
import org.apache.ignite.table.Tuple;
import org.apache.ignite.table.partition.Partition;
import org.apache.ignite.tx.Transaction;
import org.apache.ignite.tx.TransactionOptions;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Opt-in three-node diagnostic using the application's compact-row contract, not production data.
 */
@EnabledIfEnvironmentVariable(named = "IGNITE_KLINE_DIAGNOSTIC", matches = "true")
@TestMethodOrder(OrderAnnotation.class)
public class ItKlineCompactDiagnosticTest extends BaseSqlIntegrationTest {
    private static final String TABLE = "CN_KLINE_1DAY_COMPACT";
    private static final String INDEX = "KLINE_SYMBOL_YEAR_IDX";
    private static final int SYMBOLS = 1000;
    private static final int FIRST_YEAR = 2020;
    private static final int YEARS = 5;
    private static final int BARS = 250;
    private static final String[] BLOBS = {
        "DATES", "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME", "TURNOVER", "NUM_TRADES"
    };
    private static final String COLUMNS =
            "SYMBOL, COMPACT_VAL, DATES, OPEN, HIGH, LOW, CLOSE, VOLUME, TURNOVER, NUM_TRADES,"
                    + " UPDATED_AT";
    private static final String DDL =
            "(symbol VARCHAR, compact_val INT, dates VARBINARY(65536), open VARBINARY(65536), high"
                + " VARBINARY(65536), low VARBINARY(65536), close VARBINARY(65536), volume"
                + " VARBINARY(65536), turnover VARBINARY(65536), num_trades VARBINARY(65536),"
                + " updated_at BIGINT, PRIMARY KEY(symbol, compact_val)) COLOCATE BY(symbol) ZONE"
                + " SYMBOL_ZONE";
    private static final Path EVIDENCE =
            Path.of(
                            System.getenv()
                                    .getOrDefault(
                                            "IGNITE_KLINE_EVIDENCE",
                                            "build/kline-compact-diagnostic"))
                    .toAbsolutePath();
    private final List<String> samples = new ArrayList<>();
    private final List<String> summary = new ArrayList<>();
    private final List<String> requests = new ArrayList<>();
    private final List<String> paired = new ArrayList<>();

    @Override
    protected String getNodeBootstrapConfigTemplate() {
        try {
            Files.createDirectories(EVIDENCE);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return super.getNodeBootstrapConfigTemplate()
                + "\nignite.sql.copy { enabled=true, importRoots=[\""
                + EVIDENCE
                + "\"], exportRoots=[\""
                + EVIDENCE
                + "\"] }";
    }

    @BeforeAll
    void seed() throws Exception {
        samples.add("case,iteration,milliseconds,rows,payload_bytes,checksum");
        summary.add("case,cold_ms,p50_ms,p95_ms,rows,payload_bytes,checksum");
        requests.add("case,message,count");
        paired.add(
                "phase,case,round,milliseconds,gc_count_delta,gc_millis_delta,rows,payload_bytes");
        sql("CREATE ZONE SYMBOL_ZONE WITH STORAGE_PROFILES='default', PARTITIONS=32, REPLICAS=3");
        sql("CREATE TABLE " + TABLE + " " + DDL);
        List<Tuple> batch = new ArrayList<>();
        long start = System.nanoTime();
        for (int symbol = 0; symbol < SYMBOLS; symbol++) {
            for (int year = FIRST_YEAR; year < FIRST_YEAR + YEARS; year++) {
                batch.add(row(symbol, year));
                if (batch.size() == 128) {
                    CLUSTER.node(0).tables().table(TABLE).recordView().upsertAll(null, batch);
                    batch.clear();
                }
            }
        }
        if (!batch.isEmpty()) {
            CLUSTER.node(0).tables().table(TABLE).recordView().upsertAll(null, batch);
        }
        assertQuery("SELECT COUNT(*) FROM " + TABLE).returns((long) SYMBOLS * YEARS).check();
        gatherStatistics();
        Files.writeString(
                EVIDENCE.resolve("dataset.txt"),
                "shape=synthetic actual-DDL/codec-compatible\n"
                        + "nodes=3\npartitions=32\nreplicas=3\nsymbols="
                        + SYMBOLS
                        + "\nyears="
                        + YEARS
                        + "\nbarsPerRow="
                        + BARS
                        + "\nblobColumns=8\npayloadBytesPerRow="
                        + (BARS * 8 * BLOBS.length)
                        + "\nrows="
                        + SYMBOLS * YEARS
                        + "\nseedMillis="
                        + millis(System.nanoTime() - start)
                        + "\n");
    }

    @Test
    @Order(1)
    void compareSameKeysAndValuesBeforeIndex() throws Exception {
        runCases(CLUSTER.node(0), "embedded-before");
        String address =
                "127.0.0.1:"
                        + TestWrappers.unwrapIgniteImpl(CLUSTER.node(0)).clientAddress().port();
        try (IgniteClient client = IgniteClient.builder().addresses(address).build()) {
            runCases(client, "thin-before");
        }
        interleaved("before");
        save();
    }

    private void runCases(Ignite api, String prefix) throws Exception {
        List<Tuple> one = keys(1, 1);
        measure(prefix + "-kv-ro-point", () -> kv(api, one, true, false), 20);
        String point = "SELECT " + COLUMNS + " FROM " + TABLE + " WHERE SYMBOL=? AND COMPACT_VAL=?";
        Object[] pointArgs = {symbol(0), FIRST_YEAR};
        plan(api, prefix + "-sql-point", point, pointArgs);
        measure(
                prefix + "-sql-auto-point",
                () -> query(api, point, pointArgs, false, false, 1024),
                20);
        measure(
                prefix + "-sql-ro-point",
                () -> query(api, point, pointArgs, true, false, 1024),
                20);

        List<Tuple> singleYear = keys(500, 1);
        String in = sqlQuery(500, 1, false, false);
        Object[] inArgs = arguments(500, 1, false);
        Snapshot expectedOne = kv(api, singleYear, true, false);
        plan(api, prefix + "-sql-in-500x1", in, inArgs);
        measure(
                prefix + "-kv-ro-500x1",
                () -> checked(kv(api, singleYear, true, false), expectedOne),
                8);
        measure(
                prefix + "-kv-auto-500x1",
                () -> checked(kv(api, singleYear, false, false), expectedOne),
                8);
        measure(
                prefix + "-sql-in-500x1",
                () -> checked(query(api, in, inArgs, false, false, 1024), expectedOne),
                8);

        List<Tuple> multiYear = keys(100, 5);
        Snapshot expected = kv(api, multiYear, true, false);
        String range = sqlQuery(100, 5, true, false);
        Object[] rangeArgs = arguments(100, 5, true);
        String discrete = sqlQuery(100, 5, false, false);
        Object[] discreteArgs = arguments(100, 5, false);
        plan(api, prefix + "-sql-range-100x5", range, rangeArgs);
        plan(api, prefix + "-sql-in-in-100x5", discrete, discreteArgs);
        measure(
                prefix + "-kv-ro-100x5",
                () -> checked(kv(api, multiYear, true, false), expected),
                8);
        measure(
                prefix + "-sql-range-100x5",
                () -> checked(query(api, range, rangeArgs, false, false, 1024), expected),
                8);
        measure(
                prefix + "-sql-ro-range-100x5",
                () -> checked(query(api, range, rangeArgs, true, false, 1024), expected),
                8);
        measure(
                prefix + "-sql-in-in-100x5",
                () -> checked(query(api, discrete, discreteArgs, false, false, 1024), expected),
                8);
        Snapshot projected = kv(api, multiYear, true, true);
        String projection = range.replace(COLUMNS, "SYMBOL, COMPACT_VAL, DATES, CLOSE");
        plan(api, prefix + "-sql-project-100x5", projection, rangeArgs);
        measure(
                prefix + "-kv-ro-project-100x5",
                () -> checked(kv(api, multiYear, true, true), projected),
                8);
        measure(
                prefix + "-sql-project-100x5",
                () -> checked(query(api, projection, rangeArgs, false, true, 1024), projected),
                8);
        measure(
                prefix + "-sql-page64-100x5",
                () -> checked(query(api, range, rangeArgs, false, false, 64), expected),
                8);
    }

    @Test
    @Order(2)
    void parquetRoundTripOnCompactBlobs() throws Exception {
        Path file = EVIDENCE.resolve("cn_kline_1day_compact.parquet");
        HeapSampler exportHeap = new HeapSampler();
        long start = System.nanoTime();
        try (exportHeap) {
            assertEquals(
                    (long) SYMBOLS * YEARS,
                    copy(
                            "COPY FROM "
                                    + TABLE
                                    + " ("
                                    + COLUMNS
                                    + ") INTO '"
                                    + file
                                    + "' FORMAT PARQUET"));
        }
        long exportNanos = System.nanoTime() - start;
        sql("CREATE TABLE KLINE_PARQUET_TARGET " + DDL);
        HeapSampler importHeap = new HeapSampler();
        start = System.nanoTime();
        try (importHeap) {
            assertEquals(
                    (long) SYMBOLS * YEARS,
                    copy(
                            "COPY FROM '"
                                    + file
                                    + "' INTO KLINE_PARQUET_TARGET ("
                                    + COLUMNS
                                    + ") FORMAT PARQUET"));
        }
        long importNanos = System.nanoTime() - start;
        Snapshot source = scanTable(TABLE);
        Snapshot target = scanTable("KLINE_PARQUET_TARGET");
        checked(target, source);
        Files.writeString(
                EVIDENCE.resolve("parquet-roundtrip.txt"),
                "rows="
                        + source.rows
                        + "\npayloadBytes="
                        + source.bytes
                        + "\nparquetBytes="
                        + Files.size(file)
                        + "\nexportMillis="
                        + millis(exportNanos)
                        + "\nimportMillis="
                        + millis(importNanos)
                        + "\nchecksum="
                        + source.checksum
                        + "\nmatch=true\n"
                        + "exportHeap="
                        + exportHeap
                        + "\nimportHeap="
                        + importHeap
                        + "\n");
    }

    @Test
    @Order(3)
    void isolateSortedIndexEffect() throws Exception {
        sql("CREATE INDEX " + INDEX + " ON " + TABLE + " (SYMBOL, COMPACT_VAL)");
        Awaitility.await()
                .atMost(Duration.ofSeconds(60))
                .until(
                        () -> {
                            List<List<Object>> status =
                                    sql(
                                            "SELECT STATUS FROM SYSTEM.INDEXES WHERE INDEX_NAME=?",
                                            INDEX);
                            return !status.isEmpty() && "AVAILABLE".equals(status.get(0).get(0));
                        });
        gatherStatistics();
        List<Tuple> keys = keys(100, 5);
        Snapshot expected = kv(CLUSTER.node(0), keys, true, false);
        Object[] args = arguments(100, 5, true);
        String range = sqlQuery(100, 5, true, false);
        String forced = sqlQuery(100, 5, true, true);
        plan(CLUSTER.node(0), "embedded-after-auto-range", range, args);
        plan(CLUSTER.node(0), "embedded-after-forced-range", forced, args);
        measure(
                "embedded-after-auto-range",
                () -> checked(query(CLUSTER.node(0), range, args, false, false, 1024), expected),
                8);
        measure(
                "embedded-after-forced-range",
                () -> checked(query(CLUSTER.node(0), forced, args, false, false, 1024), expected),
                8);
        measure(
                "embedded-after-kv-ro-range",
                () -> checked(kv(CLUSTER.node(0), keys, true, false), expected),
                8);
        interleaved("after");
        save();
    }

    @Test
    @Order(4)
    void isolateReplicaSafeTimeWait() throws Exception {
        Ignite api = CLUSTER.node(0);
        Table table = api.tables().table(TABLE);
        InternalTable internal = TestWrappers.unwrapTableImpl(table).internalTable();
        String local = TestWrappers.unwrapIgniteImpl(api).name();
        Set<Integer> backups = new HashSet<>();
        for (Tuple key : keys(100, 5)) {
            Partition partition = table.partitionManager().partitionAsync(key).join();
            if (!local.equals(
                    table.partitionManager().primaryReplicaAsync(partition).join().name())) {
                backups.add(((HashPartition) partition).partitionId());
            }
        }
        List<String> result =
                new ArrayList<>(
                        List.of(
                                "mode,round,read_ms,lagging_backup_partitions,max_observed_safe_time_wait_ms"));
        for (int round = 0; round < 10; round++) {
            for (boolean delayed : List.of(false, true)) {
                kv(api, keys(100, 5), false, false);
                Transaction tx = api.transactions().begin(new TransactionOptions().readOnly(true));
                try {
                    HybridTimestamp timestamp =
                            TestWrappers.unwrapInternalTransaction(tx).readTimestamp();
                    if (delayed) {
                        Thread.sleep(250);
                    }
                    AtomicLong maxWait = new AtomicLong();
                    List<CompletableFuture<Void>> waits = new ArrayList<>();
                    int lagging = 0;
                    long start = System.nanoTime();
                    for (int partition : backups) {
                        var tracker = internal.getPartitionSafeTimeTracker(partition);
                        if (tracker.current().compareTo(timestamp) < 0) {
                            lagging++;
                        }
                        waits.add(
                                tracker.waitFor(timestamp)
                                        .thenRun(
                                                () ->
                                                        maxWait.accumulateAndGet(
                                                                System.nanoTime() - start,
                                                                Math::max)));
                    }
                    assertEquals(500, table.keyValueView().getAll(tx, keys(100, 5)).size());
                    long elapsed = System.nanoTime() - start;
                    CompletableFuture.allOf(waits.toArray(CompletableFuture[]::new)).join();
                    tx.commit();
                    result.add(
                            String.format(
                                    Locale.ROOT,
                                    "%s,%d,%.6f,%d,%.6f",
                                    delayed ? "delay250" : "immediate",
                                    round,
                                    millis(elapsed),
                                    lagging,
                                    millis(maxWait.get())));
                } catch (Throwable error) {
                    tx.rollback();
                    throw error;
                }
            }
        }
        Files.write(EVIDENCE.resolve("replica-safe-time.csv"), result);
    }

    @Test
    @Order(5)
    void probeLargeBinaryStatistics() throws Exception {
        List<ParquetColumn> columns = new ArrayList<>();
        for (String name : BLOBS) {
            columns.add(new ParquetColumn(name, ColumnType.BYTE_ARRAY, 0, 0, true));
        }
        Path file = EVIDENCE.resolve("ddl-max-blobs.parquet");
        try (ParquetRows.Writer writer =
                new ParquetRows.Writer(file, columns, "SNAPPY", 200000000, 33554432, 16777216)) {
            Random random = new Random(47);
            for (int i = 0; i < 140; i++) {
                Object[] values = new Object[BLOBS.length];
                for (int j = 0; j < values.length; j++) {
                    byte[] bytes = new byte[65536];
                    random.nextBytes(bytes);
                    values[j] = bytes;
                }
                writer.write(values);
            }
            writer.finish();
        }
        ParquetRows.inspect(file, 200000000);
    }

    private Snapshot scanTable(String table) {
        return query(
                CLUSTER.node(0),
                "SELECT " + COLUMNS + " FROM " + table,
                new Object[0],
                false,
                false,
                1024);
    }

    private long copy(String sql) {
        try (ResultSet<SqlRow> result = CLUSTER.node(0).sql().execute(null, sql)) {
            return result.next().longValue(0);
        }
    }

    private static Snapshot kv(Ignite api, List<Tuple> keys, boolean readOnly, boolean projected) {
        Transaction tx =
                readOnly ? api.transactions().begin(new TransactionOptions().readOnly(true)) : null;
        try {
            KeyValueView<Tuple, Tuple> view = api.tables().table(TABLE).keyValueView();
            Map<Tuple, Tuple> values = view.getAll(tx, keys);
            Snapshot result = new Snapshot();
            for (Map.Entry<Tuple, Tuple> entry : values.entrySet()) {
                Tuple key = entry.getKey();
                Tuple row = entry.getValue();
                if (row == null) {
                    continue;
                }
                result.addKey(key.stringValue("SYMBOL"), key.intValue("COMPACT_VAL"));
                for (String column : projected ? new String[] {"DATES", "CLOSE"} : BLOBS) {
                    result.addBlob(row.bytesValue(column));
                }
            }
            if (tx != null) {
                tx.commit();
            }
            return result;
        } catch (Throwable error) {
            if (tx != null) {
                tx.rollback();
            }
            throw error;
        }
    }

    private static Snapshot query(
            Ignite api,
            String sql,
            Object[] args,
            boolean readOnly,
            boolean projected,
            int pageSize) {
        Transaction tx =
                readOnly ? api.transactions().begin(new TransactionOptions().readOnly(true)) : null;
        try {
            Statement statement =
                    api.sql().statementBuilder().query(sql).pageSize(pageSize).build();
            Snapshot result = new Snapshot();
            try (ResultSet<SqlRow> rows = api.sql().execute(tx, statement, args)) {
                while (rows.hasNext()) {
                    SqlRow row = rows.next();
                    result.addKey(row.stringValue(0), row.intValue(1));
                    for (int i = 2; i < (projected ? 4 : 10); i++) {
                        result.addBlob(row.bytesValue(i));
                    }
                }
            }
            if (tx != null) {
                tx.commit();
            }
            return result;
        } catch (Throwable error) {
            if (tx != null) {
                tx.rollback();
            }
            throw error;
        }
    }

    private static Snapshot checked(Snapshot actual, Snapshot expected) {
        assertEquals(expected.rows, actual.rows);
        assertEquals(expected.bytes, actual.bytes);
        assertEquals(expected.checksum, actual.checksum);
        return actual;
    }

    private void measure(String name, Supplier<Snapshot> reader, int count) throws Exception {
        long start = System.nanoTime();
        Snapshot last = reader.get();
        long cold = System.nanoTime() - start;
        for (int i = 0; i < 3; i++) {
            reader.get();
        }
        long[] times = new long[count];
        for (int i = 0; i < count; i++) {
            start = System.nanoTime();
            last = reader.get();
            times[i] = System.nanoTime() - start;
            samples.add(
                    String.format(
                            Locale.ROOT,
                            "%s,%d,%.6f,%d,%d,%d",
                            name,
                            i,
                            millis(times[i]),
                            last.rows,
                            last.bytes,
                            last.checksum));
        }
        Arrays.sort(times);
        summary.add(
                String.format(
                        Locale.ROOT,
                        "%s,%.6f,%.6f,%.6f,%d,%d,%d",
                        name,
                        millis(cold),
                        millis(times[count / 2]),
                        millis(times[(int) Math.ceil(count * 0.95) - 1]),
                        last.rows,
                        last.bytes,
                        last.checksum));
        captureRequests(name, reader);
        save();
        System.out.printf(
                Locale.ROOT,
                "KLINE_CASE %s p50=%.3fms p95=%.3fms rows=%d bytes=%d%n",
                name,
                millis(times[count / 2]),
                millis(times[(int) Math.ceil(count * 0.95) - 1]),
                last.rows,
                last.bytes);
    }

    private void plan(Ignite api, String name, String query, Object[] args) throws Exception {
        for (String kind : List.of("PLAN", "MAPPING")) {
            try (ResultSet<SqlRow> rows =
                    api.sql().execute(null, "EXPLAIN " + kind + " FOR " + query, args)) {
                assertTrue(rows.hasNext());
                Files.writeString(
                        EVIDENCE.resolve(name + "-" + kind.toLowerCase(Locale.ROOT) + ".txt"),
                        rows.next().stringValue(0));
            }
        }
    }

    private void save() throws IOException {
        Files.write(EVIDENCE.resolve("latency-samples.csv"), samples);
        Files.write(EVIDENCE.resolve("latency-summary.csv"), summary);
        Files.write(EVIDENCE.resolve("request-counts.csv"), requests);
        Files.write(EVIDENCE.resolve("interleaved.csv"), paired);
    }

    /**
     * Counts actual local/remote replica requests outside the timed region; never drops a message.
     */
    private void captureRequests(String name, Supplier<Snapshot> reader) {
        Map<String, LongAdder> counts = new ConcurrentHashMap<>();
        List<IgniteImpl> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            IgniteImpl node = TestWrappers.unwrapIgniteImpl(CLUSTER.node(i));
            nodes.add(node);
            assertEquals(null, node.dropMessagesPredicate());
            node.dropMessages(
                    (recipient, message) -> {
                        String type = message.getClass().getSimpleName();
                        if (type.startsWith("ReadOnly") || type.startsWith("ReadWrite")) {
                            String direction = node.name().equals(recipient) ? "local." : "remote.";
                            counts.computeIfAbsent(direction + type, k -> new LongAdder())
                                    .increment();
                        }
                        return false;
                    });
        }
        try {
            reader.get();
        } finally {
            nodes.forEach(IgniteImpl::stopDroppingMessages);
        }
        counts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(e -> requests.add(name + "," + e.getKey() + "," + e.getValue().sum()));
    }

    /**
     * Interleaves equivalent 500-row reads and records GC deltas to expose order/warmup effects.
     */
    private void interleaved(String phase) throws Exception {
        List<Tuple> keys = keys(100, 5);
        Snapshot expected = kv(CLUSTER.node(0), keys, true, false);
        String range = sqlQuery(100, 5, true, false);
        Object[] args = arguments(100, 5, true);
        List<String> names = new ArrayList<>(List.of("KV_RO", "KV_AUTO", "SQL_AUTO", "SQL_RO"));
        Map<String, Supplier<Snapshot>> reads = new HashMap<>();
        reads.put("KV_RO", () -> kv(CLUSTER.node(0), keys, true, false));
        reads.put("KV_AUTO", () -> kv(CLUSTER.node(0), keys, false, false));
        reads.put("SQL_AUTO", () -> query(CLUSTER.node(0), range, args, false, false, 1024));
        reads.put("SQL_RO", () -> query(CLUSTER.node(0), range, args, true, false, 1024));
        try (Recording recording = new Recording(Configuration.getConfiguration("profile"))) {
            recording.enable("ignite.KlineRead");
            recording.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(5));
            recording.start();
            Random order = new Random(23);
            for (int round = -5; round < 20; round++) {
                Collections.shuffle(names, order);
                for (String name : names) {
                    long gcCount = gc(false);
                    long gcMillis = gc(true);
                    long start = System.nanoTime();
                    ReadEvent event = new ReadEvent();
                    event.caseName = name;
                    event.begin();
                    Snapshot result = checked(reads.get(name).get(), expected);
                    event.commit();
                    long elapsed = System.nanoTime() - start;
                    if (round >= 0) {
                        paired.add(
                                String.format(
                                        Locale.ROOT,
                                        "%s,%s,%d,%.6f,%d,%d,%d,%d",
                                        phase,
                                        name,
                                        round,
                                        millis(elapsed),
                                        gc(false) - gcCount,
                                        gc(true) - gcMillis,
                                        result.rows,
                                        result.bytes));
                    }
                }
            }
            recording.stop();
            recording.dump(EVIDENCE.resolve(phase + "-interleaved.jfr"));
        }
    }

    private static long gc(boolean time) {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(
                        bean ->
                                Math.max(
                                        0,
                                        time
                                                ? bean.getCollectionTime()
                                                : bean.getCollectionCount()))
                .sum();
    }

    @Name("ignite.KlineRead")
    private static class ReadEvent extends Event {
        public String caseName;
    }

    private static double millis(long nanos) {
        return nanos / 1000000.0;
    }

    private static String symbol(int index) {
        return String.format(Locale.ROOT, "%06d", index + 1);
    }

    private static List<Tuple> keys(int symbols, int years) {
        List<Tuple> keys = new ArrayList<>();
        for (int i = 0; i < symbols; i++) {
            for (int y = 0; y < years; y++) {
                keys.add(
                        Tuple.create().set("SYMBOL", symbol(i)).set("COMPACT_VAL", FIRST_YEAR + y));
            }
        }
        return keys;
    }

    private static String sqlQuery(int symbols, int years, boolean range, boolean forceIndex) {
        return "SELECT "
                + (forceIndex ? "/*+ FORCE_INDEX(" + INDEX + ") */ " : "")
                + COLUMNS
                + " FROM "
                + TABLE
                + " WHERE SYMBOL IN ("
                + String.join(",", Collections.nCopies(symbols, "?"))
                + ") AND "
                + (range
                        ? "COMPACT_VAL BETWEEN ? AND ?"
                        : "COMPACT_VAL IN ("
                                + String.join(",", Collections.nCopies(years, "?"))
                                + ")");
    }

    private static Object[] arguments(int symbols, int years, boolean range) {
        Object[] result = new Object[symbols + (range ? 2 : years)];
        for (int i = 0; i < symbols; i++) {
            result[i] = symbol(i);
        }
        if (range) {
            result[symbols] = FIRST_YEAR;
            result[symbols + 1] = FIRST_YEAR + years - 1;
        } else {
            for (int y = 0; y < years; y++) {
                result[symbols + y] = FIRST_YEAR + y;
            }
        }
        return result;
    }

    private static Tuple row(int symbol, int year) {
        ByteBuffer[] blobs = new ByteBuffer[BLOBS.length];
        for (int i = 0; i < blobs.length; i++) {
            blobs[i] = ByteBuffer.allocate(BARS * 8);
        }
        Random random = new Random(symbol * 10000L + year);
        LocalDate day = LocalDate.of(year, 1, 1);
        double price = 10 + symbol * 0.03;
        for (int bar = 0; bar < BARS; bar++) {
            while (day.getDayOfWeek() == DayOfWeek.SATURDAY
                    || day.getDayOfWeek() == DayOfWeek.SUNDAY) {
                day = day.plusDays(1);
            }
            price *= 1 + (random.nextDouble() - 0.5) * 0.05;
            long volume = 10000 + random.nextInt(100000);
            blobs[0].putLong(day.atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli());
            blobs[1].putDouble(price);
            blobs[2].putDouble(price * 1.01);
            blobs[3].putDouble(price * 0.99);
            blobs[4].putDouble(price * 1.005);
            blobs[5].putLong(volume);
            blobs[6].putDouble(volume * price);
            blobs[7].putLong(volume / 100);
            day = day.plusDays(1);
        }
        Tuple row =
                Tuple.create()
                        .set("SYMBOL", symbol(symbol))
                        .set("COMPACT_VAL", year)
                        .set("UPDATED_AT", 1722475800000L);
        for (int i = 0; i < BLOBS.length; i++) {
            row.set(BLOBS[i], blobs[i].array());
        }
        return row;
    }

    private static class HeapSampler implements AutoCloseable {
        private final MemoryMXBean bean = ManagementFactory.getMemoryMXBean();
        private final long start = bean.getHeapMemoryUsage().getUsed();
        private final AtomicLong peak = new AtomicLong(start);
        private final ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();
        private long end;

        HeapSampler() {
            scheduler.scheduleAtFixedRate(
                    () -> peak.accumulateAndGet(bean.getHeapMemoryUsage().getUsed(), Math::max),
                    0,
                    10,
                    TimeUnit.MILLISECONDS);
        }

        @Override
        public void close() {
            end = bean.getHeapMemoryUsage().getUsed();
            peak.accumulateAndGet(end, Math::max);
            scheduler.shutdownNow();
        }

        @Override
        public String toString() {
            return "start:" + start + ",peak:" + peak.get() + ",end:" + end;
        }
    }

    private static final class Snapshot {
        long rows;
        long bytes;
        long checksum;

        void addKey(String symbol, int year) {
            rows++;
            checksum += (long) symbol.hashCode() * 31 + year;
        }

        void addBlob(byte[] value) {
            if (value != null) {
                CRC32C crc = new CRC32C();
                crc.update(value);
                bytes += value.length;
                checksum += crc.getValue();
            }
        }
    }
}
