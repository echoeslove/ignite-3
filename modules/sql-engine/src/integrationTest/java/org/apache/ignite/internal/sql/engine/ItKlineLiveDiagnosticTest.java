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

import static org.apache.ignite.internal.TestWrappers.unwrapIgniteImpl;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;
import org.apache.ignite.Ignite;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.app.IgniteImpl;
import org.apache.ignite.internal.sql.BaseSqlIntegrationTest;
import org.apache.ignite.sql.ResultSet;
import org.apache.ignite.sql.SqlRow;
import org.apache.ignite.table.Tuple;
import org.apache.ignite.tx.Transaction;
import org.apache.ignite.tx.TransactionOptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer.OrderAnnotation;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Opt-in equivalent KV/SQL reads using the current day-live DDL and synthetic scalar rows. */
@EnabledIfEnvironmentVariable(named = "IGNITE_KLINE_DIAGNOSTIC", matches = "true")
@TestMethodOrder(OrderAnnotation.class)
public class ItKlineLiveDiagnosticTest extends BaseSqlIntegrationTest {
    private static final String TABLE = "CN_KLINE_1DAY_LIVE";
    private static final int SYMBOLS = 6000;
    private static final int DATE = 20261019;
    private static final String[] VALUES = {
        "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME", "TURNOVER", "NUM_TRADES", "SFLAG"
    };
    private static final String COLUMNS =
            "SYMBOL,TRADE_DATE,OPEN,HIGH,LOW,CLOSE,VOLUME,TURNOVER,NUM_TRADES,SFLAG";
    private static final Path EVIDENCE =
            Path.of(
                            System.getenv()
                                    .getOrDefault(
                                            "IGNITE_KLINE_EVIDENCE", "build/kline-live-diagnostic"))
                    .toAbsolutePath();
    private final List<String> samples =
            new ArrayList<>(List.of("phase,case,round,milliseconds,rows"));
    private final List<String> requests = new ArrayList<>(List.of("phase,case,message,count"));

    @BeforeAll
    void seed() throws Exception {
        Files.createDirectories(EVIDENCE);
        sql("CREATE ZONE SYMBOL_ZONE WITH STORAGE_PROFILES='default', PARTITIONS=32, REPLICAS=3");
        sql(
                "CREATE TABLE "
                        + TABLE
                        + " (symbol VARCHAR(16), open DOUBLE, high DOUBLE, low DOUBLE, close"
                        + " DOUBLE, volume BIGINT, turnover DOUBLE, num_trades BIGINT, sflag"
                        + " TINYINT, trade_date INT, PRIMARY KEY(symbol,trade_date)) COLOCATE"
                        + " BY(symbol) ZONE SYMBOL_ZONE");
        loadDays(0, 1);
    }

    @Test
    @Order(1)
    void compareSingleTradingDay() throws Exception {
        runGroup(CLUSTER.node(0), "one-day-embedded-1", 1, 1, false, 20);
        runGroup(CLUSTER.node(0), "one-day-embedded-100", 100, 1, false, 20);
        try (Recording recording = new Recording(Configuration.getConfiguration("profile"))) {
            recording.enable("jdk.ExecutionSample").withPeriod(java.time.Duration.ofMillis(5));
            recording.start();
            runGroup(CLUSTER.node(0), "one-day-embedded-500", 500, 1, true, 20);
            recording.stop();
            recording.dump(EVIDENCE.resolve("live-500.jfr"));
        }
        String address = "127.0.0.1:" + unwrapIgniteImpl(CLUSTER.node(0)).clientAddress().port();
        try (IgniteClient client = IgniteClient.builder().addresses(address).build()) {
            runGroup(client, "one-day-thin-500", 500, 1, true, 20);
        }
    }

    @Test
    @Order(2)
    void compareWithFiveTradingDays() throws Exception {
        loadDays(1, 5);
        runGroup(CLUSTER.node(0), "five-day-embedded-500-date", 500, 1, true, 20);
        List<Tuple> keys = keys(500, 5);
        Object[] symbols = args(500, false);
        String query = selectQuery(500, false, false, false);
        plan("five-day-embedded-500-all-dates", query, symbols);
        Map<String, Supplier<Map<String, List<Object>>>> reads = new LinkedHashMap<>();
        reads.put("KV_RO_ALL_DATES", () -> kv(CLUSTER.node(0), keys, true, false));
        reads.put("SQL_AUTO_SYMBOL_ONLY", () -> query(CLUSTER.node(0), query, symbols, false));
        measure("five-day-embedded-500-all-dates", reads, 20);
    }

    @Test
    @Order(3)
    void observeSortedIndexFanOut() throws Exception {
        sql("CREATE INDEX LIVE_SYMBOL_DATE_IDX ON " + TABLE + " (SYMBOL,TRADE_DATE)");
        org.awaitility.Awaitility.await()
                .atMost(java.time.Duration.ofSeconds(60))
                .until(
                        () ->
                                "AVAILABLE"
                                        .equals(
                                                sql("SELECT STATUS FROM SYSTEM.INDEXES WHERE"
                                                        + " INDEX_NAME='LIVE_SYMBOL_DATE_IDX'")
                                                        .get(0)
                                                        .get(0)));
        gatherStatistics();
        runGroup(CLUSTER.node(0), "five-day-indexed-100", 100, 1, false, 5);
        runGroup(CLUSTER.node(0), "five-day-indexed-500", 500, 1, false, 5);
    }

    private void runGroup(Ignite api, String phase, int count, int days, boolean extras, int rounds)
            throws Exception {
        List<Tuple> keys = keys(count, days);
        Object[] parameters = args(count, true);
        String query = selectQuery(count, true, false, false);
        plan(phase, query, parameters);
        Map<String, Supplier<Map<String, List<Object>>>> reads = new LinkedHashMap<>();
        reads.put("KV_AUTO", () -> kv(api, keys, false, false));
        reads.put("KV_RO", () -> kv(api, keys, true, false));
        reads.put("SQL_AUTO_PARAM", () -> query(api, query, parameters, false));
        reads.put("SQL_RO_PARAM", () -> query(api, query, parameters, true));
        if (extras) {
            String literal = selectQuery(count, true, true, false);
            plan(phase + "-literal", literal, new Object[0]);
            reads.put("SQL_AUTO_LITERAL", () -> query(api, literal, new Object[0], false));
            String projected = selectQuery(count, true, false, true);
            Map<String, List<Object>> expected = kv(api, keys, true, true);
            // Compare projections to the same projection, rather than comparing unequal result
            // payloads.
            Supplier<Map<String, List<Object>>> sqlProjection =
                    () -> query(api, projected, parameters, false);
            for (int i = 0; i < 3; i++) {
                assertEquals(expected, sqlProjection.get());
            }
            long start = System.nanoTime();
            assertEquals(expected, sqlProjection.get());
            Files.writeString(
                    EVIDENCE.resolve(phase + "-projection.txt"),
                    "rows="
                            + expected.size()
                            + "\nvalidationMillis="
                            + (System.nanoTime() - start) / 1e6
                            + "\n");
            if (phase.startsWith("one-day")) {
                String symbolOnly = selectQuery(count, false, false, false);
                plan(phase + "-symbol-only", symbolOnly, args(count, false));
                reads.put(
                        "SQL_AUTO_SYMBOL_ONLY",
                        () -> query(api, symbolOnly, args(count, false), false));
            }
        }
        measure(phase, reads, rounds);
    }

    private void measure(
            String phase, Map<String, Supplier<Map<String, List<Object>>>> reads, int rounds)
            throws Exception {
        Map<String, List<Object>> expected = reads.values().iterator().next().get();
        List<String> names = new ArrayList<>(reads.keySet());
        Random random = new Random(71);
        for (int round = -5; round < rounds; round++) {
            Collections.shuffle(names, random);
            for (String name : names) {
                long start = System.nanoTime();
                Map<String, List<Object>> actual = reads.get(name).get();
                long elapsed = System.nanoTime() - start;
                assertEquals(expected, actual);
                if (round >= 0) {
                    samples.add(
                            String.format(
                                    Locale.ROOT,
                                    "%s,%s,%d,%.6f,%d",
                                    phase,
                                    name,
                                    round,
                                    elapsed / 1e6,
                                    actual.size()));
                }
            }
        }
        for (String name : names) {
            countRequests(phase, name, reads.get(name));
        }
        Files.write(EVIDENCE.resolve("live-latency.csv"), samples);
        Files.write(EVIDENCE.resolve("live-requests.csv"), requests);
    }

    private void countRequests(String phase, String name, Supplier<?> read) {
        Map<String, LongAdder> counts = new ConcurrentHashMap<>();
        List<IgniteImpl> nodes = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            IgniteImpl node = unwrapIgniteImpl(CLUSTER.node(i));
            nodes.add(node);
            assertEquals(null, node.dropMessagesPredicate());
            node.dropMessages(
                    (recipient, message) -> {
                        String type = message.getClass().getSimpleName();
                        if (type.startsWith("ReadOnly") || type.startsWith("ReadWrite")) {
                            counts.computeIfAbsent(
                                            (node.name().equals(recipient) ? "local." : "remote.")
                                                    + type,
                                            k -> new LongAdder())
                                    .increment();
                        }
                        return false;
                    });
        }
        try {
            read.get();
        } finally {
            nodes.forEach(IgniteImpl::stopDroppingMessages);
        }
        counts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(
                        e ->
                                requests.add(
                                        phase
                                                + ","
                                                + name
                                                + ","
                                                + e.getKey()
                                                + ","
                                                + e.getValue().sum()));
    }

    private static Map<String, List<Object>> kv(
            Ignite api, List<Tuple> keys, boolean readOnly, boolean projected) {
        Transaction tx =
                readOnly ? api.transactions().begin(new TransactionOptions().readOnly(true)) : null;
        try {
            Map<String, List<Object>> result = new HashMap<>();
            var view = api.tables().table(TABLE).keyValueView();
            for (int from = 0; from < keys.size(); from += 512) {
                for (var entry :
                        view.getAll(tx, keys.subList(from, Math.min(keys.size(), from + 512)))
                                .entrySet()) {
                    if (entry.getValue() == null) {
                        continue;
                    }
                    List<Object> values = new ArrayList<>();
                    for (String name : projected ? new String[] {"CLOSE"} : VALUES) {
                        values.add(entry.getValue().value(name));
                    }
                    result.put(
                            entry.getKey().stringValue("SYMBOL")
                                    + ":"
                                    + entry.getKey().intValue("TRADE_DATE"),
                            values);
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

    private static Map<String, List<Object>> query(
            Ignite api, String query, Object[] args, boolean readOnly) {
        Transaction tx =
                readOnly ? api.transactions().begin(new TransactionOptions().readOnly(true)) : null;
        try {
            Map<String, List<Object>> result = new HashMap<>();
            try (ResultSet<SqlRow> rows = api.sql().execute(tx, query, args)) {
                while (rows.hasNext()) {
                    SqlRow row = rows.next();
                    List<Object> values = new ArrayList<>();
                    for (int i = 2; i < row.columnCount(); i++) {
                        values.add(row.value(i));
                    }
                    result.put(row.stringValue(0) + ":" + row.intValue(1), values);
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

    private void loadDays(int fromDay, int untilDay) {
        List<Tuple> batch = new ArrayList<>();
        var view = CLUSTER.node(0).tables().table(TABLE).recordView();
        for (int i = 0; i < SYMBOLS; i++) {
            for (int day = fromDay; day < untilDay; day++) {
                batch.add(
                        Tuple.create()
                                .set("SYMBOL", symbol(i))
                                .set("TRADE_DATE", DATE + day)
                                .set("OPEN", 10.0 + i)
                                .set("HIGH", 10.5 + i)
                                .set("LOW", 9.5 + i)
                                .set("CLOSE", 10.1 + i)
                                .set("VOLUME", 1000L + day)
                                .set("TURNOVER", 10000.0 + i)
                                .set("NUM_TRADES", 10L + day)
                                .set("SFLAG", (byte) 0));
                if (batch.size() == 256) {
                    view.upsertAll(null, batch);
                    batch.clear();
                }
            }
        }
        if (!batch.isEmpty()) {
            view.upsertAll(null, batch);
        }
        gatherStatistics();
    }

    private static String symbol(int i) {
        return String.format(Locale.ROOT, "%06d", i + 1);
    }

    private static List<Tuple> keys(int count, int days) {
        List<Tuple> result = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            for (int d = 0; d < days; d++) {
                result.add(Tuple.create().set("SYMBOL", symbol(i)).set("TRADE_DATE", DATE + d));
            }
        }
        return result;
    }

    private static String selectQuery(int count, boolean date, boolean literal, boolean projected) {
        List<String> items = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            items.add(literal ? "'" + symbol(i) + "'" : "?");
        }
        return "SELECT "
                + (projected ? "SYMBOL,TRADE_DATE,CLOSE" : COLUMNS)
                + " FROM "
                + TABLE
                + " WHERE SYMBOL IN ("
                + String.join(",", items)
                + ")"
                + (date ? " AND TRADE_DATE=" + (literal ? DATE : "?") : "");
    }

    private static Object[] args(int count, boolean date) {
        Object[] result = new Object[count + (date ? 1 : 0)];
        for (int i = 0; i < count; i++) {
            result[i] = symbol(i);
        }
        if (date) {
            result[count] = DATE;
        }
        return result;
    }

    private void plan(String name, String query, Object[] args) throws Exception {
        for (String kind : List.of("PLAN", "MAPPING")) {
            try (ResultSet<SqlRow> rows =
                    CLUSTER.node(0)
                            .sql()
                            .execute(null, "EXPLAIN " + kind + " FOR " + query, args)) {
                Files.writeString(
                        EVIDENCE.resolve(name + "-" + kind.toLowerCase(Locale.ROOT) + ".txt"),
                        rows.next().stringValue(0));
            }
        }
    }
}
