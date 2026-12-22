/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.cassandra.cdc;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.cassandra.bridge.CassandraVersion;
import org.apache.cassandra.bridge.CdcBridgeFactory;
import org.apache.cassandra.cdc.api.KeyspaceTypeKey;
import org.apache.cassandra.cdc.api.RangeTombstoneData;
import org.apache.cassandra.cdc.avro.AvroByteRecordTransformer;
import org.apache.cassandra.cdc.avro.AvroConstants;
import org.apache.cassandra.cdc.avro.AvroSchemas;
import org.apache.cassandra.cdc.avro.CdcEventUtils;
import org.apache.cassandra.cdc.avro.CqlToAvroSchemaConverter;
import org.apache.cassandra.cdc.avro.TestSchemaStore;
import org.apache.cassandra.cdc.msg.CdcEvent;
import org.apache.cassandra.cdc.test.CdcTestBase;
import org.apache.cassandra.cdc.test.CdcTester;
import org.apache.cassandra.spark.data.CqlField;
import org.apache.cassandra.spark.data.CqlTable;
import org.apache.cassandra.spark.utils.test.TestSchema;

import static org.apache.cassandra.cdc.test.CdcTester.testWith;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that exercise the CDC-to-Avro byte-serialization pipeline ({@code cdc_bytes.avsc}),
 */
public class AvroByteRecordTransformerTest extends CdcTestBase
{
    private static final int NUM_ROWS = 50;

    private CqlToAvroSchemaConverter getConverter(CassandraVersion version)
    {
        CqlToAvroSchemaConverter converter = CdcBridgeFactory.getCqlToAvroSchemaConverter(version);
        assertThat(converter).isNotNull();
        return converter;
    }

    /**
     * Build the Avro byte transformer by converting the CQL table schema
     * into an Avro schema and registering it in the test schema store.
     */
    private AvroByteRecordTransformer buildTransformer(CqlToAvroSchemaConverter converter,
                                                        CqlTable cqlTable,
                                                        TestSchemaStore schemaStore)
    {
        Schema avroSchema = converter.convert(cqlTable);
        String namespace = cqlTable.keyspace() + "." + cqlTable.table();
        schemaStore.registerSchema(namespace, avroSchema);

        Function<KeyspaceTypeKey, CqlField.CqlType> typeLookup = key -> bridge.parseType(key.type);
        return new AvroByteRecordTransformer(schemaStore, typeLookup);
    }

    /**
     * Deserialize a byte payload using the table's Avro schema from the schema store.
     */
    private GenericRecord deserializePayload(ByteBuffer payloadBytes, GenericDatumReader<GenericRecord> reader) throws IOException
    {
        byte[] bytes = new byte[payloadBytes.remaining()];
        payloadBytes.get(bytes);
        return reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testTtlDeletedAtByteAvroEncoding(CassandraVersion version)
    {
        AvroSchemas.registerLogicalTypes();
        CqlToAvroSchemaConverter converter = getConverter(version);

        int ttlSeconds = 3600;
        long beforeTestEpochSec = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());

        TestSchema.Builder schemaBuilder = TestSchema.builder(bridge)
                                                     .withPartitionKey("pk", bridge.uuid())
                                                     .withColumn("c1", bridge.bigint())
                                                     .withColumn("c2", bridge.text());

        AtomicReference<CqlTable> tableRef = new AtomicReference<>();
        testWith(bridge, cdcBridge, commitLogDir, schemaBuilder)
        .withNumRows(NUM_ROWS)
        .clearWriters()
        .withWriter((tester, rows, writer) -> {
            tableRef.set(tester.cqlTable);
            for (int i = 0; i < tester.numRows; i++)
            {
                TestSchema.TestRow testRow = CdcTester.newUniqueRow(tester.schema, rows);
                testRow.setTTL(ttlSeconds);
                writer.accept(testRow, TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()));
            }
        })
        .withCdcEventChecker((testRows, events) -> {
            long afterTestEpochSec = TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());
            assertThat(events).hasSize(NUM_ROWS);

            TestSchemaStore schemaStore = new TestSchemaStore();
            AvroByteRecordTransformer transformer = buildTransformer(converter, tableRef.get(), schemaStore);
            String namespace = tableRef.get().keyspace() + "." + tableRef.get().table();

            for (CdcEvent event : events)
            {
                GenericData.Record record = transformer.transform(event);
                assertThat(record).isNotNull();

                // Validate header-level fields
                assertThat(record.get(AvroConstants.SOURCE_TABLE_KEY).toString()).isEqualTo(event.table);
                assertThat(record.get(AvroConstants.SOURCE_KEYSPACE_KEY).toString()).isEqualTo(event.keyspace);
                assertThat(record.get(AvroConstants.OPERATION_TYPE_KEY).toString()).isEqualTo("INSERT");
                assertThat(record.get(AvroConstants.TIMESTAMP_KEY)).isNotNull();
                assertThat(record.get(AvroConstants.VERSION_KEY).toString()).isEqualTo(AvroConstants.CURRENT_VERSION);

                // TTL record should be present
                Object ttlField = record.get(AvroConstants.TTL_KEY);
                assertThat(ttlField).isNotNull();
                GenericRecord ttlRecord = (GenericRecord) ttlField;

                // Validate TTL value
                assertThat(ttlRecord.get(AvroConstants.TTL_KEY)).isEqualTo(ttlSeconds);

                // Validate deletedAt is a Long (confirms long type in cdc_bytes.avsc)
                Object deletedAt = ttlRecord.get(AvroConstants.DELETED_AT_KEY);
                assertThat(deletedAt).isInstanceOf(Long.class);

                // Validate deletedAt is approximately nowInSeconds + TTL
                long deletedAtValue = (Long) deletedAt;
                assertThat(deletedAtValue)
                    .as("deletedAt should be approximately nowInSeconds + TTL")
                    .isBetween(beforeTestEpochSec + ttlSeconds, afterTestEpochSec + ttlSeconds);

                // Validate payload: bytes in the byte schema need deserialization to verify content
                Object payloadObj = record.get(AvroConstants.PAYLOAD_KEY);
                assertThat(payloadObj).isInstanceOf(ByteBuffer.class);
                GenericRecord payloadRecord;
                try
                {
                    payloadRecord = deserializePayload((ByteBuffer) payloadObj,
                                                        schemaStore.getReader(namespace, null));
                }
                catch (IOException e)
                {
                    throw new RuntimeException("Failed to deserialize payload", e);
                }
                assertThat(payloadRecord.get("pk")).isNotNull();
            }
        })
        .run();
    }

    /**
     * The {@code range} field of a {@code DELETE_RANGE} event must describe the deleted VALUE range
     * regardless of the clustering order.
     */
    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testRangeDeleteAvroEncodingForDescendingClusteringOrder(CassandraVersion version)
    {
        AvroSchemas.registerLogicalTypes();
        CqlToAvroSchemaConverter converter = getConverter(version);

        long lower = 100L;
        long upper = 200L;

        TestSchema.Builder schemaBuilder = TestSchema.builder(bridge)
                                                     .withPartitionKey("pk", bridge.uuid())
                                                     .withClusteringKey("ck", bridge.bigint())
                                                     .withSortOrder(CqlField.SortOrder.DESC)
                                                     .withColumn("c1", bridge.text());

        AtomicReference<CqlTable> tableRef = new AtomicReference<>();
        testWith(bridge, cdcBridge, commitLogDir, schemaBuilder)
        .withNumRows(1)
        .clearWriters()
        .withWriter((tester, rows, writer) -> {
            tableRef.set(tester.cqlTable);
            TestSchema.TestRow testRow = CdcTester.newUniqueRow(tester.schema, rows);
            testRow.setRangeTombstones(Collections.singletonList(
            new RangeTombstoneData(new RangeTombstoneData.Bound(new Object[]{upper}, false),
                                   new RangeTombstoneData.Bound(new Object[]{lower}, true))));
            writer.accept(testRow, TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()));
        })
        .withCdcEventChecker((testRows, events) -> {
            assertThat(events).hasSize(1);
            CdcEvent event = events.get(0);
            assertThat(event.getKind()).isEqualTo(CdcEvent.Kind.RANGE_DELETE);

            TestSchemaStore schemaStore = new TestSchemaStore();
            AvroByteRecordTransformer transformer = buildTransformer(converter, tableRef.get(), schemaStore);
            String namespace = tableRef.get().keyspace() + "." + tableRef.get().table();
            GenericDatumReader<GenericRecord> reader = schemaStore.getReader(namespace, null);

            GenericData.Record record = transformer.transform(event);
            Object payloadObj = record.get(AvroConstants.PAYLOAD_KEY);
            assertThat(payloadObj).isInstanceOf(ByteBuffer.class);

            GenericRecord payloadRecord;
            try
            {
                payloadRecord = deserializePayload((ByteBuffer) payloadObj, reader);
            }
            catch (IOException e)
            {
                throw new RuntimeException("Failed to deserialize payload", e);
            }
            assertThat(payloadRecord.get("pk")).isNotNull();

            @SuppressWarnings("unchecked")
            List<GenericRecord> rangePredicates = (List<GenericRecord>) record.get(AvroConstants.RANGE_KEY);
            assertThat(rangePredicates).as("range predicates should be published for a range deletion")
                                       .hasSize(2);

            Map<String, Long> valueByOperator = new HashMap<>();
            for (GenericRecord predicate : rangePredicates)
            {
                assertThat(predicate.get(AvroConstants.FIELD_KEY).toString()).isEqualTo("ck");
                String operator = predicate.get(AvroConstants.RANGE_PREDICATE_KEY).toString();
                ByteBuffer valueBytes = (ByteBuffer) predicate.get(AvroConstants.VALUE_KEY);
                try
                {
                    GenericRecord decodedValue = deserializePayload(valueBytes, reader);
                    valueByOperator.put(operator, (Long) decodedValue.get("ck"));
                }
                catch (IOException e)
                {
                    throw new RuntimeException("Failed to decode range predicate value", e);
                }
            }

            assertThat(valueByOperator)
                .as("range predicates should describe the deleted VALUE range [%d, %d), not storage order",
                    lower, upper)
                .containsEntry("GTE", lower)
                .containsEntry("LT", upper);
        })
        .run();
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testDescendingRangeAfterEquality(CassandraVersion version)
    {
        // DELETE FROM tbl1
        //  WHERE pk = ?
        //    AND a = 10
        //    AND b = 20
        //    AND c >= 100
        //    AND c < 200;
        testCompositeRangeDeletes(Collections.singletonList(range(10L, 20L, 200L, false,
                                                                  10L, 20L, 100L, true)),
                                  event -> assertThat(predicates(event))
                                           .containsExactlyInAnyOrder("a EQ 10", "b EQ 20", "c LT 200", "c GTE 100"));
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testAscendingRangeAfterEquality(CassandraVersion version)
    {
        // DELETE FROM tbl1
        //  WHERE pk = ?
        //    AND a = 10
        //    AND b > 100
        //    AND b <= 200;
        testCompositeRangeDeletes(Collections.singletonList(range(10L, 100L, null, false,
                                                                  10L, 200L, null, true)),
                                  event -> assertThat(predicates(event))
                                           .containsExactlyInAnyOrder("a EQ 10", "b GT 100", "b LTE 200"));
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testOneSideDescendingRange(CassandraVersion version)
    {
        // DELETE FROM tbl1
        //  WHERE pk = ?
        //    AND a = 10
        //    AND b = 20
        //    AND c >= 100;
        testCompositeRangeDeletes(Collections.singletonList(range(10L, 20L, null, true,
                                                                  10L, 20L, 100L, true)),
                                  event -> assertThat(predicates(event))
                                           .containsExactlyInAnyOrder("a EQ 10", "b EQ 20", "c GTE 100"));
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testMultipleRangesWithSameSuffix(CassandraVersion version)
    {
        // DELETE FROM tbl1
        //  WHERE pk = ?
        //    AND a IN (10, 11)
        //    AND b = 20
        //    AND c >= 100
        //    AND c < 200;
        testCompositeRangeDeletes(Arrays.asList(range(10L, 20L, 200L, false, 10L, 20L, 100L, true),
                                                range(11L, 20L, 200L, false, 11L, 20L, 100L, true)),
                                  event -> {
                                      assertThat(event.getRangeTombstoneList()).hasSize(2);
                                      assertThat(predicates(event)).containsExactlyInAnyOrder(
                                      "a IN 10", "a IN 11", "b EQ 20", "c LT 200", "c GTE 100");
                                  });
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testDisjointRangesWithDifferentBounds(CassandraVersion version)
    {
        // BEGIN BATCH
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 10
        //       AND b = 20
        //       AND c >= 100
        //       AND c < 200;
        //
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 10
        //       AND b = 20
        //       AND c >= 300
        //       AND c < 400;
        // APPLY BATCH;
        //
        // Equivalent to two range deletes in the same partition and equality prefix:
        // [100, 200) and [300, 400).
        assertUnsupportedRanges(Arrays.asList(range(10L, 20L, 200L, false, 10L, 20L, 100L, true),
                                              range(10L, 20L, 400L, false, 10L, 20L, 300L, true)),
                                "multiple range deletions with different bounds as flat predicates");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testMultipleRangesWithCorrelatedPrefixes(CassandraVersion version)
    {
        // BEGIN BATCH
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 10
        //       AND b = 20
        //       AND c >= 100
        //       AND c < 200;
        //
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 11
        //       AND b = 21
        //       AND c >= 100
        //       AND c < 200;
        // APPLY BATCH;
        //
        // should render "(a=10 AND b=20) OR (a=11 AND b=21)", not "a IN (10,11) AND b IN (20,21)".
        // The latter also deletes (10,21) and (11,20).
        assertUnsupportedRanges(Arrays.asList(range(10L, 20L, 200L, false, 10L, 20L, 100L, true),
                                              range(11L, 21L, 200L, false, 11L, 21L, 100L, true)),
                                "correlated clustering prefixes as independent IN predicates");
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testDifferentEqualityPrefixLengths(CassandraVersion version)
    {
        // BEGIN BATCH
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 10
        //       AND b >= 100
        //       AND b < 200;
        //
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 11
        //       AND b = 20
        //       AND c >= 100
        //       AND c < 200;
        // APPLY BATCH;
        assertUnsupportedRanges(Arrays.asList(
                                range(10L, 100L, null, true,
                                      10L, 200L, null, false),
                                range(11L, 20L, 200L, false,
                                      11L, 20L, 100L, true)),
                                "tuple or disjoint range deletions as flat predicates");
    }



    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testTupleRangeCannotBeFlattened(CassandraVersion version)
    {
        // BEGIN BATCH
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 5
        //       AND b > 2;
        //
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a < 5
        //       AND a > 3;
        //
        //    DELETE FROM tbl1
        //     WHERE pk = ?
        //       AND a = 3
        //       AND b <= 1;
        // APPLY BATCH;
        //
        // The logical DELETE represents below expression, but it cannot be rendered
        // in single Avro message due to flat "RangePredicate".
        // (a = 5 AND b > 2) OR (a < 5 AND a > 3) OR (a = 3 AND b <= 1)
        testCompositeRangeDeletes(Collections.singletonList(range(5L, 2L, null, false,
                                                                  3L, 1L, null, true)),
                                  event -> assertThatThrownBy(() -> predicates(event))
                                           .isInstanceOf(UnsupportedOperationException.class));
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testCompleteCartesianProduct(CassandraVersion version)
    {
        // DELETE FROM tbl1
        //  WHERE pk = ?
        //    AND a IN (10, 11)
        //    AND b IN (20, 30)
        //    AND c >= 100
        //    AND c < 200;
        List<RangeTombstoneData> ranges = Arrays.asList(
        range(10L, 20L, 200L, false, 10L, 20L, 100L, true),
        range(10L, 30L, 200L, false, 10L, 30L, 100L, true),
        range(11L, 20L, 200L, false, 11L, 20L, 100L, true),
        range(11L, 30L, 200L, false, 11L, 30L, 100L, true));
        testCompositeRangeDeletes(ranges, event -> {
            assertThat(event.getRangeTombstoneList()).hasSize(4);
            assertThat(predicates(event)).containsExactlyInAnyOrder(
            "a IN 10", "a IN 11", "b IN 20", "b IN 30", "c LT 200", "c GTE 100");
        });
    }

    @ParameterizedTest
    @MethodSource("org.apache.cassandra.cdc.test.TestVersionSupplier#testVersions")
    public void testIncompleteCartesianProduct(CassandraVersion version)
    {
        // DELETE FROM tbl1
        //  WHERE pk = ?
        //    AND (a, b) IN ((10, 20), (10, 30), (11, 20))
        //    AND c >= 100
        //    AND c < 200;
        List<RangeTombstoneData> ranges = Arrays.asList(
        range(10L, 20L, 200L, false, 10L, 20L, 100L, true),
        range(10L, 30L, 200L, false, 10L, 30L, 100L, true),
        range(11L, 20L, 200L, false, 11L, 20L, 100L, true));
        assertUnsupportedRanges(ranges, "correlated clustering prefixes as independent IN predicates");
    }

    private void assertUnsupportedRanges(List<RangeTombstoneData> ranges, String reason)
    {
        testCompositeRangeDeletes(ranges, event -> {
            assertThat(event.getRangeTombstoneList()).hasSize(ranges.size());
            assertThatThrownBy(() -> predicates(event))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining(reason);
        });
    }

    /**
     * Created table:
     * <pre>
     * CREATE TABLE tbl1 (
     *     pk uuid,
     *     a bigint,
     *     b bigint,
     *     c bigint,
     *     v text,
     *     PRIMARY KEY (pk, a, b, c)
     * ) WITH CLUSTERING ORDER BY (a DESC, b ASC, c DESC)
     *    AND cdc = true;
     * </pre>
     */
    private void testCompositeRangeDeletes(List<RangeTombstoneData> ranges, Consumer<CdcEvent> checker)
    {
        TestSchema.Builder schemaBuilder = TestSchema.builder(bridge)
                                                     .withPartitionKey("pk", bridge.uuid())
                                                     .withClusteringKey("a", bridge.bigint())
                                                     .withSortOrder(CqlField.SortOrder.DESC)
                                                     .withClusteringKey("b", bridge.bigint())
                                                     .withSortOrder(CqlField.SortOrder.ASC)
                                                     .withClusteringKey("c", bridge.bigint())
                                                     .withSortOrder(CqlField.SortOrder.DESC)
                                                     .withColumn("v", bridge.text());
        testWith(bridge, cdcBridge, commitLogDir, schemaBuilder)
        .withNumRows(1)
        .clearWriters()
        .withWriter((tester, rows, writer) -> {
            TestSchema.TestRow row = CdcTester.newUniqueRow(tester.schema, rows);
            row.setRangeTombstones(ranges);
            writer.accept(row, TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()));
        })
        .withCdcEventChecker((testRows, events) -> {
            assertThat(events).hasSize(1);
            CdcEvent event = events.get(0);
            assertThat(event.getKind()).isEqualTo(CdcEvent.Kind.RANGE_DELETE);
            checker.accept(event);
        })
        .run();
    }

    private static RangeTombstoneData range(Long startA, Long startB, Long startC, boolean startInclusive,
                                            Long endA, Long endB, Long endC, boolean endInclusive)
    {
        return new RangeTombstoneData(new RangeTombstoneData.Bound(new Object[]{startA, startB, startC}, startInclusive),
                                      new RangeTombstoneData.Bound(new Object[]{endA, endB, endC}, endInclusive));
    }

    private static List<String> predicates(CdcEvent event)
    {
        List<String> result = new ArrayList<>();
        for (Map<String, Object> predicate : CdcEventUtils.getRangeTombstone(event, v -> v.getValue().getLong()))
        {
            result.add(predicate.get(AvroConstants.FIELD_KEY) + " "
                       + predicate.get(AvroConstants.RANGE_PREDICATE_KEY) + " "
                       + predicate.get(AvroConstants.VALUE_KEY));
        }
        return result;
    }
}
