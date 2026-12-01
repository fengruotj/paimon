# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Read pipeline for system tables.

Mirrors the user-facing surface of :class:`TableRead` (``to_arrow``,
``to_pandas``, ``to_iterator``, ``to_record_batch_iterator``,
``to_duckdb``) so callers reach for the same API as a regular data
table. The implementation operates purely on the in-memory PyArrow
tables produced by :class:`SystemSplit` — no manifest reads, no data
files.
"""

import re
from datetime import datetime
from typing import Any, Dict, Iterator, List, Optional, TYPE_CHECKING

import pandas
import pyarrow

from pypaimon.common.predicate import Like, Predicate, _timestamp_literal_in_field_units
from pypaimon.read.split import Split
from pypaimon.schema.data_types import (
    AtomicType, DataField, PyarrowFieldParser)
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.system.system_table_scan import SystemSplit

if TYPE_CHECKING:  # pragma: no cover - type-only import
    from pypaimon.table.system.system_table import SystemTable


_PREDICATE_NOT_SUPPORTED = "This predicate is not supported on system tables"
_STRING_PREDICATES = ("startsWith", "endsWith", "contains", "like")

# Value comparisons (equal / greater-than / is-in / ...) have no PyArrow
# compute kernel for nested columns such as ``$files.write_cols`` or
# ``$table_indexes.dv_ranges``; only null checks work there.
_COMPARISON_NEEDS_SCALAR = ("isNull", "isNotNull")
_TIMESTAMP_NANOS_PER_UNIT = {"s": 1000000000, "ms": 1000000, "us": 1000, "ns": 1}


class SystemTableRead:
    """In-memory read pipeline backed by a single SystemSplit."""

    def __init__(
        self,
        system_table: "SystemTable",
        read_type: List[DataField],
        predicate: Optional[Predicate],
        limit: Optional[int],
    ):
        self.system_table = system_table
        self.read_type = read_type
        self.predicate = predicate
        self.limit = limit

    def to_arrow(self, splits: List[Split]) -> pyarrow.Table:
        return self._materialise(splits)

    def to_pandas(self, splits: List[Split]) -> pandas.DataFrame:
        return self.to_arrow(splits).to_pandas()

    def to_iterator(self, splits: List[Split]) -> Iterator[dict]:
        arrow_table = self.to_arrow(splits)
        column_names = arrow_table.schema.names
        for batch in arrow_table.to_batches():
            py_columns = [batch.column(i).to_pylist()
                          for i in range(batch.num_columns)]
            for row_idx in range(batch.num_rows):
                yield {column_names[c]: py_columns[c][row_idx]
                       for c in range(batch.num_columns)}

    def to_record_batch_iterator(
        self, splits: List[Split]
    ) -> Iterator[pyarrow.RecordBatch]:
        for batch in self.to_arrow(splits).to_batches():
            yield batch

    def to_duckdb(
        self,
        splits: List[Split],
        table_name: str,
        connection: Optional[Any] = None,
    ):
        import duckdb

        con = connection or duckdb.connect(database=":memory:")
        con.register(table_name, self.to_arrow(splits))
        return con

    def _materialise(self, splits: List[Split]) -> pyarrow.Table:
        from pypaimon.read.push_down_utils import (
            predicate_field_names, predicate_supports_arrow_filter, rewrite_predicate_indices)

        predicate = self.predicate
        if predicate is not None and not isinstance(predicate, Predicate):
            # Preserve the public error contract for non-Predicate filter
            # objects (e.g. ``with_filter(object())``): predicate_supports_
            # arrow_filter dereferences ``.method`` and would otherwise leak
            # an internal AttributeError.
            raise NotImplementedError(_PREDICATE_NOT_SUPPORTED)
        has_string_filter = self._validate_filter(predicate) if predicate is not None else False
        if predicate is not None and not has_string_filter and not predicate_supports_arrow_filter(
            predicate
        ):
            raise NotImplementedError(_PREDICATE_NOT_SUPPORTED)

        if not splits:
            return self._empty_table()

        row_predicate = None
        arrow_predicate = None
        if has_string_filter:
            predicate_fields = predicate_field_names(predicate)
            filter_fields = [f for f in self.system_table.row_type().fields if f.name in predicate_fields]
            row_predicate = rewrite_predicate_indices(predicate, filter_fields)
            timestamp_fields = {
                f.name: PyarrowFieldParser.from_paimon_type(f.type) for f in filter_fields
            }
            timestamp_fields = {name: field_type for name, field_type in timestamp_fields.items()
                                if pyarrow.types.is_timestamp(field_type)}
            # to_pylist() returns Python row values. Convert Arrow literals on the
            # rebound leaves without modifying the caller's shared literal lists.
            leaves = []
            pending = [row_predicate]
            while pending:
                current = pending.pop()
                if current.method in ("and", "or"):
                    pending.extend(current.literals)
                    continue
                leaves.append(current)
                field_type = timestamp_fields.get(current.field)
                if field_type is None:
                    continue
                for value in current.literals or []:
                    if value is None or (isinstance(value, pyarrow.Scalar) and not value.is_valid):
                        continue
                    if isinstance(value, pyarrow.TimestampScalar):
                        compatible = (value.type.tz is None) == (field_type.tz is None)
                    else:
                        compatible = (isinstance(value, datetime) and value is not pandas.NaT
                                      and (value.utcoffset() is None) == (field_type.tz is None))
                    if not compatible:
                        # Keep other literal types and timezone mismatches on the existing path.
                        del timestamp_fields[current.field]
                        break
            for current in leaves:
                if current.field in timestamp_fields and current.literals:
                    # Preserve valid timestamp values that as_py() maps to pandas NaT.
                    # Scale Python integers instead of casting whole columns to int64 ns.
                    literals = []
                    for value in current.literals:
                        if value is None or (isinstance(value, pyarrow.Scalar) and not value.is_valid):
                            literals.append(None)
                        elif isinstance(value, (pyarrow.TimestampScalar, pandas.Timestamp)):
                            if isinstance(value, pandas.Timestamp):
                                value = pyarrow.scalar(value.asm8)
                            literals.append(value.value * _TIMESTAMP_NANOS_PER_UNIT[value.type.unit])
                        else:
                            literals.append(int(_timestamp_literal_in_field_units(value, "ns")))
                    current.literals = literals
                elif current.literals and any(isinstance(v, pyarrow.Scalar) for v in current.literals):
                    # Keep incompatible timestamps on the existing comparison path;
                    # eager as_py() can fail even when an OR branch is never evaluated.
                    current.literals = [
                        v.as_py() if isinstance(v, pyarrow.Scalar) and (
                            not isinstance(v, pyarrow.TimestampScalar) or not v.is_valid) else v
                        for v in current.literals]
        elif predicate is not None:
            arrow_predicate = predicate.to_arrow()

        projected_names = [f.name for f in self.read_type]
        slices: List[pyarrow.Table] = []
        for split in splits:
            if not isinstance(split, SystemSplit):
                raise TypeError(
                    "SystemTableRead expects SystemSplit but received "
                    + type(split).__name__
                )
            arrow_table = split.arrow_table()
            # Filter on the full schema before projection so a predicate may
            # reference columns that are not part of the projection.
            if row_predicate is not None:
                arrow_table = self._filter_rows(arrow_table, row_predicate, filter_fields, timestamp_fields)
            elif arrow_predicate is not None:
                arrow_table = arrow_table.filter(arrow_predicate)
            if projected_names:
                arrow_table = arrow_table.select(projected_names)
            slices.append(arrow_table)

        combined = pyarrow.concat_tables(slices)
        if self.limit is not None and combined.num_rows > self.limit:
            combined = combined.slice(0, self.limit)
        return combined.cast(PyarrowFieldParser.from_paimon_schema(self.read_type))

    def _filter_rows(
        self, arrow_table: pyarrow.Table, predicate: Predicate, fields: List[DataField],
        timestamp_fields: Dict[str, pyarrow.DataType],
    ) -> pyarrow.Table:
        # String to_arrow() conversions may silently fall back to True or None.
        # Evaluate the whole tree locally, including AND / OR.
        columns = []
        for field in fields:
            column = arrow_table.column(field.name)
            if field.name in timestamp_fields:
                scale = _TIMESTAMP_NANOS_PER_UNIT[column.type.unit]
                columns.append([None if value is None else value * scale
                                for value in column.cast(pyarrow.int64()).to_pylist()])
            else:
                columns.append(column.to_pylist())
        mask = pyarrow.array([
            self._test_row(predicate, GenericRow(list(values), fields))
            for values in zip(*columns)
        ], type=pyarrow.bool_())
        return arrow_table.filter(mask)

    def _test_row(self, predicate: Predicate, row: GenericRow) -> bool:
        if predicate.method in ("and", "or"):
            results = (self._test_row(child, row) for child in predicate.literals)
            return all(results) if predicate.method == "and" else any(results)
        if predicate.method == "like":
            value = row.get_field(predicate.index)
            # SQL '_' matches a newline too, as in Java's Like predicate.
            return value is not None and re.fullmatch(
                Like._sql_like_to_regex(predicate.literals[0]), value, flags=re.DOTALL
            ) is not None
        return predicate.test(row)

    def _validate_filter(self, predicate: Predicate) -> bool:
        """Validate operands and report whether exact row evaluation is needed.

        System tables expose list/map/row columns (e.g. ``$files.write_cols``,
        ``$table_indexes.dv_ranges``). PyArrow has no equality / comparison /
        is-in kernel for those types, so ``arrow_table.filter`` would raise an
        internal ``ArrowNotImplementedError``. Surface the documented
        ``NotImplementedError`` instead. Null checks are left alone because the
        ``is_null`` / ``is_valid`` kernels do accept nested input.
        """
        field_types = {
            f.name: f.type for f in self.system_table.row_type().fields
        }
        has_string_filter = False
        pending: List[Predicate] = [predicate]
        while pending:
            current = pending.pop()
            if current.method in ("and", "or"):
                pending.extend(current.literals or [])
                continue
            if current.method not in Predicate.testers:
                raise ValueError("Unsupported predicate method: " + current.method)
            if current.method in _COMPARISON_NEEDS_SCALAR:
                continue
            field_type = field_types.get(current.field)
            if field_type is not None and not isinstance(field_type, AtomicType):
                raise NotImplementedError(
                    "predicate pushdown of "
                    + repr(current.method)
                    + " on the non-scalar system-table column "
                    + repr(current.field)
                    + " (type "
                    + type(field_type).__name__
                    + ") is not supported; filter the resulting PyArrow / "
                    + "pandas table on the client side"
                )
            if current.method in _STRING_PREDICATES:
                if field_type is None:
                    raise ValueError("Unknown system-table column: " + repr(current.field))
                if not pyarrow.types.is_string(PyarrowFieldParser.from_paimon_type(field_type)):
                    raise NotImplementedError(
                        "String predicates require a string system-table column: " + repr(current.field))
                if (not current.literals or len(current.literals) != 1
                        or not isinstance(current.literals[0], str)):
                    raise ValueError("String predicates require a single string literal")
                if current.method == "like":
                    # Validate even when input is empty or another branch matches.
                    Like._sql_like_to_regex(current.literals[0])
                has_string_filter = True
        return has_string_filter

    def _empty_table(self) -> pyarrow.Table:
        target_schema = PyarrowFieldParser.from_paimon_schema(self.read_type)
        return pyarrow.Table.from_arrays(
            [pyarrow.array([], type=f.type) for f in target_schema],
            schema=target_schema,
        )
