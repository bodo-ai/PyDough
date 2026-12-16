"""
A user-defined collection of Pandas Dataframes.
Usage:
`pydough.dataframe_collection(name, dataframe)`

This module defines a collection that is generated from a given Pandas Dataframe.
The user must specify the name of the collection and the
name of the dataframe that has the values.

The Pandas Dataframe must have at least one column with one value.
The supported PyDough types are:
- NumericType
- BooleanType
- DatetimeType
- StringType
- UnknownType

Pandas supported datatypes:
- null
- string
- int64
- float64
- decimal
- bool
- datetime64

Mixed types columns are NOT supported.
"""

import hashlib

import pandas as pd
import pyarrow as pa
import pyarrow.types as pa_types

from pydough.types.array_type import ArrayType
from pydough.types.boolean_type import BooleanType
from pydough.types.datetime_type import DatetimeType
from pydough.types.numeric_type import NumericType
from pydough.types.pydough_type import PyDoughType
from pydough.types.string_type import StringType
from pydough.types.unknown_type import UnknownType
from pydough.user_collections.user_collections import PyDoughUserGeneratedCollection

__all__ = ["DataframeGeneratedCollection"]


class DataframeGeneratedCollection(PyDoughUserGeneratedCollection):
    """Dataframe base collection"""

    def __init__(
        self,
        name: str,
        dataframe: pd.DataFrame,
        unique_column_names: list[str | list[str]],
        column_subset: list[str] | None = None,
    ) -> None:
        if column_subset is None:
            column_subset = []
        dataframe = self.filter_dataframe(dataframe, column_subset)
        super().__init__(
            name=name,
            columns=list(dataframe.columns),
            types=self.get_dataframe_types(dataframe),
        )
        self._dataframe = dataframe
        self._unique_column_names = unique_column_names

    @property
    def types(self) -> list[PyDoughType]:
        """Return a list containing the types of the dataframe"""
        return self._types

    @property
    def dataframe(self) -> pd.DataFrame:
        """Return the dataframe"""
        return self._dataframe

    @property
    def column_names_and_types(self) -> list[tuple[str, PyDoughType]]:
        assert len(self.columns) == len(self.types)
        return list(zip(self.columns, self.types))

    @property
    def unique_column_names(self) -> list[str | list[str]]:
        return self._unique_column_names

    def __len__(self) -> int:
        return len(self._dataframe)

    def is_singular(self) -> bool:
        """Returns True if the collection is guaranteed to contain at most one row."""
        return len(self) <= 1

    def always_exists(self) -> bool:
        """Check if the dataframe collection is always non-empty."""
        return len(self) > 0

    def to_string(self) -> str:
        """Return a string representation of the dataframe collection."""
        # Include a hash of the DataFrame's contents and unique column names
        # so that two collections with the same name/shape/columns but
        # different data or uniqueness metadata (and therefore unequal per
        # `equals`) do not produce identical representations, which are
        # relied on elsewhere (e.g. Hybrid tree deduplication) to decide
        # whether two collections are the same (see GH #647, GH #648).
        content_hash = hashlib.sha256(
            (
                self.dataframe.to_csv(index=False) + repr(self.unique_column_names)
            ).encode()
        ).hexdigest()[:16]
        return (
            f"DataframeCollection("
            f"name={self.name!r}, "
            f"shape={self.dataframe.shape}, "
            f"columns={list(self.dataframe.columns)!r}, "
            f"content_hash={content_hash}"
            f")"
        )

    def to_explanation(self, verbose: bool) -> list[str]:
        """
        Return explanation lines for the DataFrame collection.
        When verbose, includes the full DataFrame contents.
        """
        lines = super().to_explanation(verbose)
        lines.insert(1, "This collection is a Pandas DataFrame.")
        if verbose:
            lines.append("DataFrame contents:")
            for line in self.dataframe.to_string().splitlines():
                lines.append(f"  {line}")
        return lines

    def equals(self, other) -> bool:
        return (
            isinstance(other, DataframeGeneratedCollection)
            and self.unique_column_names == other.unique_column_names
            and self.dataframe.equals(other.dataframe)
        )

    @staticmethod
    def get_dataframe_types(dataframe: pd.DataFrame) -> list[PyDoughType]:
        """
        Collect the PyDough types matching each
        column respectively.

        Validations:
            - The dataframe must have at least one column.
            - The dataframe must have at least one value per column.
            - The dataframe must have one datatype per column.

        Args:
            `dataframe`: The Pandas Dataframe to get the PyDouhg types from.

        Returns:
            List of PyDough types matching each column
        """
        assert len(dataframe.columns) > 0, (
            "DataFrame is empty. Must have at least one non-empty column."
        )
        assert len(dataframe) > 0, "DataFrame has no rows. Must have at least one row."

        pyd_types: list[PyDoughType] = []

        for col in dataframe.columns:
            try:
                field: pa.Field = pa.Schema.from_pandas(dataframe[[col]])
                pyd_types.append(
                    DataframeGeneratedCollection.match_pyarrow_pydough_types(
                        field.types[0], col
                    )
                )

            except pa.ArrowInvalid as e:
                raise ValueError(
                    f"Failed to infer a consistent type for column '{col}'. "
                    f"Arrow error: {e}"
                )

        return pyd_types

    @staticmethod
    def match_pyarrow_pydough_types(
        field_type: pa.DataType, field_name: str
    ) -> PyDoughType:
        """
        Match the PyArrow type with its equivalent in PyDough. Raise a ValueError
        for unsupproted types in the PyDough dataframe collection.

        Unsupported datatypes:
            - Arrays/List
            - Struct
            - Dictionary
            - Binary

        Args:
            `field_type`: The PyArrow datatype for the Pandas Dataframe column

        Returns:
            Its PyDoughType equivalent
        """
        if pa.types.is_null(field_type):
            return UnknownType()

        elif pa.types.is_boolean(field_type):
            return BooleanType()

        elif (
            pa.types.is_integer(field_type)
            or pa.types.is_floating(field_type)
            or pa.types.is_decimal(field_type)
        ):
            return NumericType()

        elif pa.types.is_string(field_type) or pa.types.is_large_string(field_type):
            return StringType()

        elif (
            pa.types.is_date(field_type)
            or pa.types.is_timestamp(field_type)
            or pa.types.is_time(field_type)
            or pa.types.is_duration(field_type)
        ):
            return DatetimeType()

        elif pa_types.is_list(field_type) or pa.types.is_large_list(field_type):
            inner_type: PyDoughType = (
                DataframeGeneratedCollection.match_pyarrow_pydough_types(
                    field_type.value_type, field_name
                )
            )
            return ArrayType(inner_type)

        # Unsupported types
        elif pa.types.is_binary(field_type) or pa.types.is_large_binary(field_type):
            raise ValueError(
                f"Binaries in column '{field_name}', are not supported for dataframe collections"
            )

        elif pa_types.is_struct(field_type):
            raise ValueError(
                f"Structs in column '{field_name}', are not supported for dataframe collections"
            )

        elif pa_types.is_dictionary(field_type):
            raise ValueError(
                f"Dictionaries in column '{field_name}', are not supported for dataframe collections"
            )

        elif pa.types.is_fixed_size_list(field_type):
            raise ValueError(
                f"Fixed-size arrays / tuples in column '{field_name}', are not supported for dataframe collections"
            )

        else:
            raise ValueError(
                f"Unknown type in column '{field_name}' for dataframe collections"
            )

    @staticmethod
    def filter_dataframe(
        dataframe: pd.DataFrame, column_subset: list[str]
    ) -> pd.DataFrame:
        """
        Filter the dataframe to include only the specified columns.

        Args:
            `dataframe`: The Pandas DataFrame to be filtered.
            `column_subset`: List of column names to keep. If empty, the original
                dataframe is returned unchanged.

        Returns:
            The filtered dataframe containing only the specified columns,
            or the original dataframe if column_subset is empty.

        Raises:
            ValueError: If one or more columns in column_subset are not
                present in the dataframe.
        """
        if not column_subset:
            # If there are not column_subset, return the dataframe as it is
            return dataframe

        missing_columns = set(column_subset) - set(dataframe.columns)

        if missing_columns:
            missing = ", ".join(sorted(missing_columns))
            raise ValueError(
                f"The following column(s) from 'column_subset' "
                f"are missing in the dataframe: {missing}"
            )

        return dataframe[column_subset]
