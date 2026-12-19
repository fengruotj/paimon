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

package org.apache.paimon.utils;

import org.apache.paimon.casting.CastExecutor;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafBinaryFunction;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Helper for applying partition predicate pushdown in system tables (BucketsTable, FilesTable,
 * FileKeyRangesTable).
 */
public class PartitionPredicateHelper {

    public static boolean applyPartitionFilter(
            SnapshotReader snapshotReader,
            List<LeafPredicate> partitionPredicates,
            FileStoreTable table) {
        if (partitionPredicates.isEmpty()) {
            return true;
        }

        RowType partitionType = table.schema().logicalPartitionType();
        List<PartitionPredicate> filters = new ArrayList<>();
        for (LeafPredicate predicate : partitionPredicates) {
            if (!(predicate.function() instanceof In)
                    && predicate.literals().stream().anyMatch(Objects::isNull)) {
                return false;
            }

            Predicate filter = tryPartitionPredicate(predicate, partitionType);
            if (filter != null) {
                filters.add(PartitionPredicate.fromPredicate(partitionType, filter));
            } else {
                filters.add(new FormattedPartitionPredicate(partitionType, predicate));
            }
        }

        // Each call replaces the previous filter. Combine all predicates before applying them.
        PartitionPredicate filter = PartitionPredicate.and(filters);
        if (partitionType.getFieldCount() == 0) {
            // An unpartitioned table always displays "{}".
            return filter.test(BinaryRow.EMPTY_ROW);
        }
        snapshotReader.withPartitionFilter(filter);
        return true;
    }

    public static boolean applyPartitionFilter(
            SnapshotReader snapshotReader,
            @Nullable LeafPredicate partitionPredicate,
            List<String> partitionKeys,
            RowType partitionType) {
        if (partitionPredicate == null) {
            return true;
        }

        if (partitionPredicate.function() instanceof Equal) {
            LinkedHashMap<String, String> partSpec =
                    parsePartitionSpec(
                            partitionPredicate.literals().get(0).toString(), partitionKeys);
            if (partSpec == null) {
                return false;
            }
            snapshotReader.withPartitionFilter(partSpec);
        } else if (partitionPredicate.function() instanceof In
                || partitionPredicate.function() instanceof LeafBinaryFunction) {
            Predicate filter =
                    toPartitionPredicate(partitionPredicate, partitionKeys, partitionType, null);
            if (filter != null) {
                snapshotReader.withPartitionFilter(filter);
            }
        }
        return true;
    }

    @Nullable
    private static Predicate tryPartitionPredicate(LeafPredicate predicate, RowType partitionType) {
        // Ranges and inequality compare the formatted partition, even for a single key.
        if (partitionType.getFieldCount() == 0
                || !(predicate.function() instanceof Equal || predicate.function() instanceof In)) {
            return null;
        }

        @SuppressWarnings("unchecked")
        CastExecutor<InternalRow, BinaryString> cast =
                (CastExecutor<InternalRow, BinaryString>)
                        CastExecutors.resolveToString(partitionType);
        // TypeUtils reports invalid literals with different exceptions depending on the type.
        try {
            return toPartitionPredicate(
                    predicate, partitionType.getFieldNames(), partitionType, cast);
        } catch (RuntimeException e) {
            // A displayed partition may not parse as the underlying type.
            return null;
        }
    }

    @Nullable
    private static Predicate toPartitionPredicate(
            LeafPredicate partitionPredicate,
            List<String> partitionKeys,
            RowType partitionType,
            @Nullable CastExecutor<InternalRow, BinaryString> partitionCast) {
        if (partitionPredicate.function() instanceof Equal
                || partitionPredicate.function() instanceof In) {
            List<Predicate> orPredicates = new ArrayList<>();
            PredicateBuilder partBuilder = new PredicateBuilder(partitionType);
            for (Object literal : partitionPredicate.literals()) {
                if (literal == null) {
                    continue;
                }
                String text = literal.toString();
                LinkedHashMap<String, String> partSpec = parsePartitionSpec(text, partitionKeys);
                // Both a null field and the string "null" are displayed as null.
                if (partitionCast != null && (partSpec == null || partSpec.containsValue("null"))) {
                    return null;
                }
                if (partSpec == null) {
                    continue;
                }
                GenericRow partition =
                        InternalRowPartitionComputer.convertSpecToInternalRow(
                                partSpec, partitionType, null);
                // Only prune by type if every literal round-trips, e.g. "{02}" becomes "{2}".
                if (partitionCast != null
                        && !text.equals(partitionCast.cast(partition).toString())) {
                    return null;
                }
                List<Predicate> andPredicates = new ArrayList<>();
                for (int i = 0; i < partitionKeys.size(); i++) {
                    andPredicates.add(partBuilder.equal(i, partition.getField(i)));
                }
                orPredicates.add(PredicateBuilder.and(andPredicates));
            }
            return orPredicates.isEmpty() ? null : PredicateBuilder.or(orPredicates);
        }

        // A comparison has one partition literal, or two if the bounds were folded into BETWEEN.
        List<Map<String, String>> specs = new ArrayList<>();
        for (Object literal : partitionPredicate.literals()) {
            Map<String, String> spec = parsePartitionSpec(literal.toString(), partitionKeys);
            if (spec == null) {
                return null;
            }
            specs.add(spec);
        }

        List<Predicate> predicates = new ArrayList<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            String key = partitionKeys.get(i);
            List<Object> literals = new ArrayList<>();
            for (Map<String, String> spec : specs) {
                Object value = TypeUtils.castFromString(spec.get(key), partitionType.getTypeAt(i));
                literals.add(value);
            }
            predicates.add(
                    new LeafPredicate(
                            partitionPredicate.function(),
                            partitionType.getTypeAt(i),
                            i,
                            key,
                            literals));
        }
        return PredicateBuilder.and(predicates);
    }

    @Nullable
    public static LinkedHashMap<String, String> parsePartitionSpec(
            String partitionStr, List<String> partitionKeys) {
        if (partitionStr.startsWith("{")) {
            partitionStr = partitionStr.substring(1);
        }
        if (partitionStr.endsWith("}")) {
            partitionStr = partitionStr.substring(0, partitionStr.length() - 1);
        }
        String[] partFields = partitionStr.split(", ", -1);
        if (partitionKeys.size() != partFields.length) {
            return null;
        }
        LinkedHashMap<String, String> partSpec = new LinkedHashMap<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            partSpec.put(partitionKeys.get(i), partFields[i]);
        }
        return partSpec;
    }

    private static class FormattedPartitionPredicate implements PartitionPredicate {

        private static final long serialVersionUID = 1L;

        private static final long MIN_DATE = LocalDate.of(0, 1, 1).toEpochDay();
        private static final long MAX_DATE = LocalDate.of(9999, 12, 31).toEpochDay();

        private final RowType partitionType;
        private final LeafFunction function;
        private final List<Object> literals;
        private transient volatile CastExecutor<InternalRow, BinaryString> cast;

        private FormattedPartitionPredicate(RowType partitionType, LeafPredicate predicate) {
            this.partitionType = partitionType;
            this.function = predicate.function();
            this.literals = new ArrayList<>();
            for (Object literal : predicate.literals()) {
                literals.add(
                        literal instanceof String
                                ? BinaryString.fromString((String) literal)
                                : literal);
            }
        }

        @Override
        public boolean test(BinaryRow partition) {
            return function.test(DataTypes.STRING(), format(partition), literals);
        }

        @Override
        public boolean test(
                long rowCount,
                InternalRow minValues,
                InternalRow maxValues,
                InternalArray nullCounts) {
            int fields = partitionType.getFieldCount();
            if (!(minValues instanceof BinaryRow)
                    || minValues.getFieldCount() != fields
                    || maxValues.getFieldCount() != fields
                    || nullCounts.size() != fields) {
                return true;
            }
            for (int i = 0; i < fields; i++) {
                if (minValues.isNullAt(i)
                        || maxValues.isNullAt(i)
                        || nullCounts.isNullAt(i)
                        || nullCounts.getLong(i) != 0) {
                    return true;
                }
            }
            // Only evaluate the formatted partition when the statistics identify one value.
            if (minValues.equals(maxValues)) {
                return test((BinaryRow) minValues);
            }
            if (fields != 1) {
                return true;
            }
            if (partitionType.getTypeAt(0).is(DataTypeRoot.DATE)) {
                // The formatted date {yyyy-MM-dd} preserves ordering for four-digit years.
                if (minValues.getInt(0) < MIN_DATE || maxValues.getInt(0) > MAX_DATE) {
                    return true;
                }
                return function.test(
                        DataTypes.STRING(),
                        rowCount,
                        format(minValues),
                        format(maxValues),
                        0L,
                        literals);
            }
            if (!partitionType.getTypeAt(0).is(DataTypeFamily.CHARACTER_STRING)) {
                return true;
            }

            // Omit the closing brace from the lower bound: "{aa}" sorts before "{a}".
            String min = minValues.getString(0).toString();
            String max = maxValues.getString(0).toString();
            return function.test(
                    DataTypes.STRING(),
                    rowCount,
                    BinaryString.fromString("{" + min),
                    formattedUpperBound(min, max),
                    0L,
                    literals);
        }

        @SuppressWarnings("unchecked")
        private BinaryString format(InternalRow partition) {
            if (cast == null) {
                cast =
                        (CastExecutor<InternalRow, BinaryString>)
                                CastExecutors.resolveToString(partitionType);
            }
            return cast.cast(partition);
        }

        private static BinaryString formattedUpperBound(String min, String max) {
            // Only a prefix of max can sort after "{max}" once the closing brace is added.
            // Start with the shortest prefix of max that is at least min.
            int end = 0;
            while (end < min.length() && min.charAt(end) == max.charAt(end)) {
                end++;
            }
            if (end < min.length()) {
                end++;
            }
            // Keep extending while the next character sorts at or above the closing brace.
            while (end < max.length() && max.charAt(end) >= '}') {
                end++;
            }
            return BinaryString.fromString("{" + max.substring(0, end) + "}");
        }
    }
}
