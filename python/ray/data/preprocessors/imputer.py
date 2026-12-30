import logging
from numbers import Number
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Union

import numpy as np
import pandas as pd
from pandas.api.types import is_categorical_dtype, is_integer_dtype

from ray.data.aggregate import Mean, TopKUnique
from ray.data.preprocessor import SerializablePreprocessorBase
from ray.data.preprocessors.utils import _Computed, _PublicField, migrate_private_fields
from ray.data.preprocessors.version_support import (
    SerializablePreprocessor as Serializable,
)
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    from ray.data.dataset import Dataset


logger = logging.getLogger(__name__)


def _is_float_number(value: Any) -> bool:
    """Return whether ``value`` is a floating-point number.

    A float fill value (for example, a mean) promotes an integer column
    to float64 even when it is integral, so the output dtype does not
    depend on whether the mean happens to have a fractional part.
    Integer fill values (constant, most_frequent) keep the integer dtype.
    """
    return isinstance(value, (float, np.floating))


@PublicAPI(stability="alpha")
@Serializable(version=1, identifier="io.ray.preprocessors.simple_imputer")
class SimpleImputer(SerializablePreprocessorBase):
    """Replace missing values with imputed values. If the column is missing from a
    batch, it will be filled with the imputed value.

    Examples:
        >>> import pandas as pd
        >>> import ray
        >>> from ray.data.preprocessors import SimpleImputer
        >>> df = pd.DataFrame({"X": [0, None, 3, 3], "Y": [None, "b", "c", "c"]})
        >>> ds = ray.data.from_pandas(df)  # doctest: +SKIP
        >>> ds.to_pandas()  # doctest: +SKIP
             X     Y
        0  0.0  None
        1  NaN     b
        2  3.0     c
        3  3.0     c

        The `"mean"` strategy imputes missing values with the mean of non-missing
        values. This strategy doesn't work with categorical data.

        >>> preprocessor = SimpleImputer(columns=["X"], strategy="mean")
        >>> preprocessor.fit_transform(ds).to_pandas()  # doctest: +SKIP
             X     Y
        0  0.0  None
        1  2.0     b
        2  3.0     c
        3  3.0     c

        The `"most_frequent"` strategy imputes missing values with the most frequent
        value in each column.

        >>> preprocessor = SimpleImputer(columns=["X", "Y"], strategy="most_frequent")
        >>> preprocessor.fit_transform(ds).to_pandas()  # doctest: +SKIP
             X  Y
        0  0.0  c
        1  3.0  b
        2  3.0  c
        3  3.0  c

        The `"constant"` strategy imputes missing values with the value specified by
        `fill_value`.

        >>> preprocessor = SimpleImputer(
        ...     columns=["Y"],
        ...     strategy="constant",
        ...     fill_value="?",
        ... )
        >>> preprocessor.fit_transform(ds).to_pandas()  # doctest: +SKIP
             X  Y
        0  0.0  ?
        1  NaN  b
        2  3.0  c
        3  3.0  c

        :class:`SimpleImputer` can also be used in append mode by providing the
        name of the output_columns that should hold the imputed values.

        >>> preprocessor = SimpleImputer(columns=["X"], output_columns=["X_imputed"], strategy="mean")
        >>> preprocessor.fit_transform(ds).to_pandas()  # doctest: +SKIP
             X     Y  X_imputed
        0  0.0  None        0.0
        1  NaN     b        2.0
        2  3.0     c        3.0
        3  3.0     c        3.0

    Args:
        columns: The columns to apply imputation to.
        strategy: How imputed values are chosen.

            * ``"mean"``: The mean of non-missing values. This strategy only works with numeric columns.
            * ``"most_frequent"``: The most common value.
            * ``"constant"``: The value passed to ``fill_value``.

        fill_value: The value to use when ``strategy`` is ``"constant"``.
        output_columns: The names of the transformed columns. If None, the transformed
            columns will be the same as the input columns. If not None, the length of
            ``output_columns`` must match the length of ``columns``, othwerwise an error
            will be raised.

    Raises:
        ValueError: if ``strategy`` is not ``"mean"``, ``"most_frequent"``, or
            ``"constant"``.
    """  # noqa: E501

    _valid_strategies = ["mean", "most_frequent", "constant"]

    _supports_deferred_fit = True

    def __init__(
        self,
        columns: List[str],
        strategy: str = "mean",
        fill_value: Optional[Union[str, Number]] = None,
        *,
        output_columns: Optional[List[str]] = None,
    ):
        super().__init__()
        self._columns = columns
        self._strategy = strategy
        self._fill_value = fill_value

        if strategy not in self._valid_strategies:
            raise ValueError(
                f"Strategy {strategy} is not supported."
                f"Supported values are: {self._valid_strategies}"
            )

        if strategy == "constant":
            # There is no information to be fitted.
            self._is_fittable = False
            if fill_value is None:
                raise ValueError(
                    '`fill_value` must be set when using "constant" strategy.'
                )

        self._output_columns = (
            SerializablePreprocessorBase._derive_and_validate_output_columns(
                columns, output_columns
            )
        )

    @property
    def columns(self) -> List[str]:
        """The columns to apply imputation to."""
        return self._columns

    @property
    def strategy(self) -> str:
        """How imputed values are chosen.

        One of ``"mean"``, ``"most_frequent"``, or ``"constant"``.
        """
        return self._strategy

    @property
    def fill_value(self) -> Optional[Union[str, Number]]:
        """The value to use when ``strategy`` is ``"constant"``."""
        return self._fill_value

    @property
    def output_columns(self) -> List[str]:
        """The names of the transformed columns.

        Same as ``columns`` if you didn't set ``output_columns``.
        """
        return self._output_columns

    def _fit(self, dataset: "Dataset") -> SerializablePreprocessorBase:
        if self._strategy == "mean":
            self._stat_computation_plan.add_aggregator(
                aggregator_fn=Mean, columns=self._columns
            )
        elif self._strategy == "most_frequent":
            # NOTE: Ties are broken by picking the smallest value, and a column
            #       with no non-null values yields no most frequent value.
            self._stat_computation_plan.add_aggregator(
                aggregator_fn=lambda col: TopKUnique(
                    on=col,
                    k=1,
                    ignore_nulls=True,
                    alias_name=f"most_frequent({col})",
                ),
                post_process_fn=lambda top: top[0] if top else None,
                columns=self._columns,
            )

        return self

    def _transform_pandas(self, df: pd.DataFrame):
        for column, output_column in zip(self._columns, self._output_columns):
            value = self._get_fill_value(column)

            if value is None:
                raise ValueError(
                    f"Column {column} has no fill value. "
                    "Check the data used to fit the SimpleImputer."
                )

            if column not in df.columns:
                # Create the column with the fill_value if it doesn't exist
                df[output_column] = value
            else:
                if (
                    output_column != column
                    # If the backing array is memory-mapped from shared memory, then the
                    # array won't be writeable.
                    or (
                        isinstance(df[column].values, np.ndarray)
                        and not df[column].values.flags.writeable
                    )
                    or is_categorical_dtype(df.dtypes[column])
                ):
                    df[output_column] = df[column].copy(deep=True)

                if (
                    is_categorical_dtype(df.dtypes[output_column])
                    and value not in df[output_column].cat.categories
                ):
                    df[output_column] = df[output_column].cat.add_categories([value])

                if is_integer_dtype(df.dtypes[output_column]) and _is_float_number(
                    value
                ):
                    # ``fillna`` casts a float fill value (for example, a
                    # mean of 0.75) to the integer dtype, silently truncating
                    # it to a whole number. Promote the column to float64
                    # first so the fill value is preserved. Integral floats
                    # promote too, so the output dtype does not depend on
                    # whether the mean has a fractional part. Integer fill
                    # values keep the integer dtype.
                    df[output_column] = df[output_column].astype("float64")

                df.fillna({output_column: value}, inplace=True)

        return df

    def _get_fill_value(self, column):
        if self._strategy == "mean":
            return self.stats_[f"mean({column})"]
        elif self._strategy == "most_frequent":
            return self.stats_[f"most_frequent({column})"]
        elif self._strategy == "constant":
            return self._fill_value
        else:
            raise ValueError(
                f"Strategy {self._strategy} is not supported. "
                f"Supported values are: {self._valid_strategies}"
            )

    def __repr__(self):
        return (
            f"{self.__class__.__name__}(columns={self._columns!r}, "
            f"strategy={self._strategy!r}, fill_value={self._fill_value!r}, "
            f"output_columns={self._output_columns!r})"
        )

    def _get_serializable_fields(self) -> Dict[str, Any]:
        return {
            "columns": self._columns,
            "output_columns": self._output_columns,
            "_fitted": getattr(self, "_fitted", None),
            "strategy": self._strategy,
            "fill_value": getattr(
                self, "_fill_value", getattr(self, "fill_value", None)
            ),
        }

    def _set_serializable_fields(self, fields: Dict[str, Any], version: int):
        # required fields
        self._columns = fields["columns"]
        self._output_columns = fields["output_columns"]
        self._strategy = fields["strategy"]
        # optional fields
        self._fitted = fields.get("_fitted")
        self._fill_value = fields.get("fill_value")

        if self._strategy == "constant":
            self._is_fittable = False

    def __setstate__(self, state: Dict[str, Any]) -> None:
        """Handle backwards compatibility for old pickled objects."""
        super().__setstate__(state)
        migrate_private_fields(
            self,
            fields={
                "_columns": _PublicField(public_field="columns"),
                "_output_columns": _PublicField(
                    public_field="output_columns",
                    default=_Computed(lambda obj: obj._columns),
                ),
                "_strategy": _PublicField(public_field="strategy"),
                "_fill_value": _PublicField(
                    public_field="fill_value",
                    default=None,
                ),  # _fill_value is optional
            },
        )
