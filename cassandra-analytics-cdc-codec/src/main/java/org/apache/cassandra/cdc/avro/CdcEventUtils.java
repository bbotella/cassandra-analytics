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

package org.apache.cassandra.cdc.avro;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.cassandra.cdc.api.KeyspaceTypeKey;
import org.apache.cassandra.cdc.avro.msg.FieldValue;
import org.apache.cassandra.cdc.msg.CdcEvent;
import org.apache.cassandra.cdc.msg.RangeTombstone;
import org.apache.cassandra.cdc.msg.Value;
import org.apache.cassandra.cdc.schemastore.SchemaStore;
import org.apache.cassandra.spark.data.CqlField;

import static org.apache.cassandra.spark.utils.MapUtils.mapOf;

public final class CdcEventUtils
{
    private CdcEventUtils()
    {
    }

    public enum OperationType
    {
        UPDATE, INSERT, DELETE, COMPLEX_ELEMENT_DELETE, DELETE_RANGE, DELETE_PARTITION
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(CdcEventUtils.class);

    // Determine the operation type given the row and the updated fields.
    // See cdc/src/resources/cdc.avsc for the defined variants.
    // Possible outcomes:
    // - INSERT, insertion
    // - UPDATE, update or cell deletion
    // - DELETE, row deletion
    // - DELETE_RANGE, range deletion
    // - DELETE_PARTITION, partition deletion
    public static GenericData.EnumSymbol getAvroOperationType(CdcEvent event, Schema avroSchema)
    {
        return new GenericData.EnumSymbol(avroSchema.getField(AvroConstants.OPERATION_TYPE_KEY).schema(),
                                          getOperationType(event));
    }

    public static OperationType getOperationType(CdcEvent event)
    {
        switch (event.getKind())
        {
            case INSERT:
                return OperationType.INSERT;
            case UPDATE:
                return OperationType.UPDATE;
            case DELETE:
            case ROW_DELETE:
                return OperationType.DELETE;
            case COMPLEX_ELEMENT_DELETE:
                return OperationType.COMPLEX_ELEMENT_DELETE;
            case RANGE_DELETE:
                return OperationType.DELETE_RANGE;
            case PARTITION_DELETE:
                return OperationType.DELETE_PARTITION;
            default:
                throw new IllegalStateException("Unknown CDC event kind: " + event.getKind());
        }
    }

    /**
     * @return the name of the column in CQL. Events name columns the way CQL statements do, quoted when needed (for
     * example {@code "my-col"} or {@code "MyCol"}), while schemas name them by the identifier itself.
     */
    public static String columnName(Value value)
    {
        return unquote(value.columnName);
    }

    private static String unquote(String name)
    {
        if (name.length() >= 2 && name.charAt(0) == '"' && name.charAt(name.length() - 1) == '"')
        {
            return name.substring(1, name.length() - 1).replace("\"\"", "\"");
        }
        return name;
    }

    /**
     * @return the Avro names of the updated columns; a partially updated UDT column is listed as its written fields,
     * e.g. {@code udt.field}
     */
    public static List<String> updatedFieldNames(CdcEvent event)
    {
        // keyed by column name and listing field names as events name them, quoted when needed
        Map<String, List<String>> updatedUdtFields = event.getUpdatedUdtFields();
        List<String> names = new ArrayList<>();
        for (Value value : updatedFields(event))
        {
            String column = AvroNames.escape(columnName(value));
            List<String> udtFields = updatedUdtFields == null ? null : updatedUdtFields.get(value.columnName);
            if (udtFields == null)
            {
                names.add(column);
            }
            else
            {
                udtFields.forEach(field -> names.add(column + '.' + AvroNames.escape(unquote(field))));
            }
        }
        return names;
    }

    public static List<Value> updatedFields(CdcEvent event)
    {
        List<Value> result = new ArrayList<>();
        Consumer<List<Value>> addAllIfNotNull = list -> {
            if (list != null)
            {
                result.addAll(list);
            }
        };
        addAllIfNotNull.accept(event.getPartitionKeys());
        addAllIfNotNull.accept(event.getStaticColumns());
        addAllIfNotNull.accept(event.getClusteringKeys());
        addAllIfNotNull.accept(event.getValueColumns());
        return result;
    }

    public static List<GenericData.Record> getRangeTombstoneAvro(CdcEvent event, Schema rangeSchema,
                                                                 Function<Value, Object> avroFieldEncoder)
    {
        List<Map<String, Object>> range = getRangeTombstone(event, avroFieldEncoder);
        if (range == null || range.isEmpty())
        {
            return null;
        }

        return range.stream().map(tuple -> {
            GenericData.Record rangeRecord = new GenericData.Record(rangeSchema);
            rangeRecord.put(AvroConstants.FIELD_KEY, tuple.get(AvroConstants.FIELD_KEY));
            rangeRecord.put(AvroConstants.RANGE_PREDICATE_KEY, new GenericData.EnumSymbol(rangeSchema, tuple.get(AvroConstants.RANGE_PREDICATE_KEY)));
            rangeRecord.put(AvroConstants.VALUE_KEY, tuple.get(AvroConstants.VALUE_KEY));
            return rangeRecord;
        }).collect(Collectors.toList());
    }

    // Returns a list of predicates of clustering keys in the clustering key definition order,
    // e.g. for ck1 and ck2, the predicates of ck1 are placed before the ones for ck2
    public static List<Map<String, Object>>
    getRangeTombstone(CdcEvent event, Function<Value, Object> encoder)
    {
        List<RangeTombstone> rangeTombstones = event.getRangeTombstoneList();
        if (rangeTombstones == null || rangeTombstones.isEmpty())
        {
            return null;
        }
        // example range tombstone for comments:
        // DELETE FROM events
        //  WHERE pk = ?
        //    AND a IN (10, 11)
        //    AND b = 20
        //    AND c >= 100
        //    AND c < 200;

        RangeTombstone firstRT = rangeTombstones.get(0);
        List<Value> start = firstRT.getStartBound();
        List<Value> end = firstRT.getEndBound();
        int prefix = findLongestPrefix(start, end);

        // stores unique values of each individual clustering column in the equality prefix
        // based on example:
        // 0 index: (a) → {10, 11}
        // 1 index: (b) → {20}
        List<Set<FieldValue>> uniqueClusteringPrefixValues = Stream.generate(() -> new HashSet<FieldValue>())
                                                                   .limit(prefix)
                                                                   .collect(Collectors.toList());
        // stores the actual combinations of prefix values
        // based on example:
        // [10, 20]
        // [11, 20]
        // it is used later to prevent invalid events for expressions like "a IN (X, Y) AND b IN (M, N)"
        Set<List<FieldValue>> prefixTuples = new HashSet<>();
        for (RangeTombstone rt : rangeTombstones)
        {
            List<Value> lower = rt.getStartBound();
            List<Value> upper = rt.getEndBound();
            int p = findLongestPrefix(lower, upper);

            int longestBound = Math.max(lower.size(), upper.size()); // one-sided ranges can have bounds of different lengths
            int rangeColumnCount = longestBound - p;
            // ensure that all tombstones have their equality prefix and range restriction at the same positions,
            // and that at most one clustering range condition remains
            if (p != prefix || rangeColumnCount > 1)
            {
                throw new UnsupportedOperationException("Cannot encode tuple or disjoint range deletions as flat predicates");
            }

            // validate that all tombstones have the same range suffix
            if (!sameRangeSuffix(firstRT, rt, prefix, true) || !sameRangeSuffix(firstRT, rt, prefix, false))
            {
                throw new UnsupportedOperationException("Cannot encode multiple range deletions with different bounds as flat predicates");
            }

            List<FieldValue> tuple = new ArrayList<>(prefix);
            for (int i = 0; i < prefix; i++)
            {
                FieldValue value = new FieldValue(lower.get(i));
                uniqueClusteringPrefixValues.get(i).add(value);
                tuple.add(value);
            }
            prefixTuples.add(tuple);
        }

        // Independent IN predicates must not introduce combinations that were not deleted.
        // Compare cardinalities without overflowing when there are many prefix columns.
        int combinations = 1;
        for (Set<FieldValue> values : uniqueClusteringPrefixValues)
        {
            combinations *= values.size();
        }
        if (combinations != prefixTuples.size())
        {
            throw new UnsupportedOperationException("Cannot encode correlated clustering prefixes as independent IN predicates");
        }

        List<Map<String, Object>> result = new ArrayList<>();
        // generate EQ and IN predicates
        for (Set<FieldValue> valueSet : uniqueClusteringPrefixValues)
        {
            for (FieldValue fv : valueSet)
            {
                result.add(makeRangePredicate(columnName(fv.value),
                                              valueSet.size() > 1 ? "IN" : "EQ",
                                              encoder.apply(fv.value)));
            }
        }

        // Range column needs direction-aware comparison operators.
        // Keep each physical bound value and inclusivity flag together.
        if (prefix < start.size())
        {
            // generate lower bound predicate
            Value v = start.get(prefix);
            result.add(makeRangePredicate(columnName(v),
                                          rangeOperator(true, firstRT.startInclusive, firstRT.isReversed(v.columnName)),
                                          encoder.apply(v)));
        }
        if (prefix < end.size())
        {
            // generate upper bound predicate
            Value v = end.get(prefix);
            result.add(makeRangePredicate(columnName(v),
                                          rangeOperator(false, firstRT.endInclusive, firstRT.isReversed(v.columnName)),
                                          encoder.apply(v)));
        }

        return result;
    }

    private static boolean sameRangeSuffix(RangeTombstone first, RangeTombstone other, int prefix, boolean isStart)
    {
        List<Value> firstBound = isStart ? first.getStartBound() : first.getEndBound();
        List<Value> otherBound = isStart ? other.getStartBound() : other.getEndBound();
        if (firstBound.size() != otherBound.size())
        {
            return false;
        }
        if (firstBound.size() == prefix)
        {
            return true;
        }

        Value firstValue = firstBound.get(prefix);
        Value otherValue = otherBound.get(prefix);
        boolean firstInclusive = isStart ? first.startInclusive : first.endInclusive;
        boolean otherInclusive = isStart ? other.startInclusive : other.endInclusive;
        return firstInclusive == otherInclusive
               && valueMatches(firstValue, otherValue)
               && first.isReversed(firstValue.columnName) == other.isReversed(otherValue.columnName);
    }

    private static String rangeOperator(boolean isStart, boolean inclusive, boolean reversed)
    {
        if (isStart != reversed)
        {
            return inclusive ? "GTE" : "GT";
        }
        return inclusive ? "LTE" : "LT";
    }

    private static Map<String, Object> makeRangePredicate(String columnName, String predicateType, Object value)
    {
        // the field is named like the field of the encoded value
        return mapOf(AvroConstants.FIELD_KEY, AvroNames.escape(columnName), AvroConstants.RANGE_PREDICATE_KEY, predicateType, AvroConstants.VALUE_KEY, value);
    }

    // return index of the longest prefix (exclusive)
    // count common columns that can be represented by equality or membership operators
    private static int findLongestPrefix(List<Value> bound1, List<Value> bound2)
    {
        int s1 = bound1.size();
        int s2 = bound2.size();
        int res = 0;
        for (int i = 0, j = 0; i < s1 && j < s2; i++, j++, res++)
        {
            Value v1 = bound1.get(i);
            Value v2 = bound2.get(j);
            if (!valueMatches(v1, v2))
            {
                return res;
            }
        }
        return res;
    }

    private static boolean valueMatches(Value v1, Value v2)
    {
        return Objects.equals(v1.columnName, v2.columnName)
               && Objects.equals(v1.columnType, v2.columnType)
               && Objects.equals(v1.getValue(), v2.getValue());
    }

    /**
     * Generate the ttl record from row. If ttl is absent, null is returned.
     *
     * @param event     cdc event
     * @param ttlSchema Avro schema for the ttl value.
     * @return record for the ttl value holding the ttl in seconds and deletedAt timestamp.
     */
    public static GenericData.Record getTTLAvro(CdcEvent event, Schema ttlSchema)
    {
        CdcEvent.TimeToLive ttl = event.getTtl();
        if (ttl == null)
        {
            return null;
        }

        GenericData.Record ttlRecord = new GenericData.Record(ttlSchema);
        ttlRecord.put(AvroConstants.TTL_KEY, ttl.ttlInSec);
        ttlRecord.put(AvroConstants.DELETED_AT_KEY, ttl.expirationTimeInSec);
        return ttlRecord;
    }

    public static Map<String, Long> getTTL(CdcEvent event)
    {
        CdcEvent.TimeToLive ttl = event.getTtl();
        if (ttl == null)
        {
            return null;
        }
        return mapOf(AvroConstants.TTL_KEY, (long) ttl.ttlInSec, AvroConstants.DELETED_AT_KEY, ttl.expirationTimeInSec);
    }

    public static UpdatedEvent getUpdatedEvent(CdcEvent event,
                                               SchemaStore store,
                                               int truncateThreshold,
                                               Function<KeyspaceTypeKey, CqlField.CqlType> typeLookup)
    {
        Schema tableSchema = store.getSchema(event.keyspace + '.' + event.table, null);
        List<String> truncatedFields = new ArrayList<>();
        GenericData.Record update = new GenericData.Record(tableSchema);
        int totalSize = 0;

        for (Value field : CdcEventUtils.updatedFields(event))
        {
            Schema.Field column = AvroDataUtils.field(tableSchema, columnName(field));
            ByteBuffer value = field.getValue();
            if (value == null) // the field is deleted
            {
                update.put(column.name(), null);
                continue;
            }

            if (totalSize + value.remaining() > truncateThreshold)
            {
                truncatedFields.add(column.name());
                continue;
            }

            totalSize += value.remaining();

            CqlField.CqlType type = typeLookup.apply(KeyspaceTypeKey.of(event.keyspace, field.columnType));
            Object javaValue = JavaTypeConverter.deserialize(type, value);
            update.put(column.name(), AvroDataUtils.toAvro(javaValue, column.schema()));
        }
        return new UpdatedEvent(update, truncatedFields);
    }

    public static class UpdatedEvent
    {
        private final GenericData.Record record;
        private final List<String> truncatedFields;

        public UpdatedEvent(GenericData.Record record, List<String> truncatedFields)
        {
            this.record = record;
            this.truncatedFields = truncatedFields;
        }

        public GenericData.Record getRecord()
        {
            return record;
        }

        public List<String> getTruncatedFields()
        {
            return truncatedFields;
        }
    }
}
