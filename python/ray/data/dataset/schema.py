"""The :class:`Schema` that ``Dataset.schema()`` returns."""

import copy
import logging
from typing import TYPE_CHECKING, List, Optional, Union

import numpy as np

from ray.data._internal.pandas_block import PandasBlockSchema
from ray.data._internal.tensor_extensions.arrow import ArrowVariableShapedTensorType
from ray.data.context import DataContext
from ray.util.annotations import PublicAPI

if TYPE_CHECKING:
    import pyarrow


logger = logging.getLogger(__name__)


@PublicAPI(stability="beta")
class Schema:
    """Dataset schema.

    Attributes:
        base_schema: The underlying Arrow or Pandas schema.
    """

    def __init__(
        self,
        base_schema: Union["pyarrow.lib.Schema", "PandasBlockSchema"],
        *,
        data_context: Optional[DataContext] = None,
    ):
        """Initialize a :class:`Schema` wrapper around an Arrow or Pandas schema.

        Args:
            base_schema: The underlying Arrow or Pandas schema.
            data_context: The data context to use for this schema.
        """
        self.base_schema = base_schema

        # Snapshot the current context, so that the config of Datasets is always
        # determined by the config at the time it was created.
        self._context = data_context or copy.deepcopy(DataContext.get_current())

    @property
    def names(self) -> List[str]:
        """Lists the columns of this Dataset."""
        from ray.data._internal.arrow_block import _is_user_visible_column

        # ``__bsp_stub`` is a physical placeholder the read path injects
        # into zero-column blocks so ``pa.concat_tables`` doesn't collapse
        # the row count. It's not part of the user-visible schema.
        return [
            name for name in self.base_schema.names if _is_user_visible_column(name)
        ]

    @property
    def types(self) -> List[Union[type[object], "pyarrow.lib.DataType"]]:
        """Lists the types of this Dataset in Arrow format

        For non-Arrow compatible types, we return "object".
        """
        import pandas as pd
        import pyarrow as pa
        from pandas.core.dtypes.dtypes import BaseMaskedDtype

        from ray.data._internal.arrow_block import _is_user_visible_column
        from ray.data._internal.tensor_extensions.arrow import (
            create_arrow_fixed_shape_tensor_type,
        )
        from ray.data.extensions import TensorDtype

        def _convert_to_pa_type(
            dtype: Union[np.dtype, pd.ArrowDtype, BaseMaskedDtype],
        ) -> pa.DataType:
            if isinstance(dtype, pd.ArrowDtype):
                return dtype.pyarrow_dtype
            elif isinstance(dtype, pd.StringDtype):
                # StringDtype is not a BaseMaskedDtype, handle separately
                return pa.string()
            elif isinstance(dtype, BaseMaskedDtype):
                dtype = dtype.numpy_dtype
            return pa.from_numpy_dtype(dtype)

        if isinstance(self.base_schema, pa.lib.Schema):
            return [
                t
                for name, t in zip(self.base_schema.names, self.base_schema.types)
                if _is_user_visible_column(name)
            ]

        arrow_types = []
        for name, dtype in zip(self.base_schema.names, self.base_schema.types):
            if not _is_user_visible_column(name):
                continue
            if isinstance(dtype, TensorDtype):
                pa_dtype = _convert_to_pa_type(dtype._dtype)
                if any(dim is None for dim in dtype._shape):
                    tensor_type = ArrowVariableShapedTensorType(
                        pa_dtype, len(dtype._shape)
                    )
                else:
                    tensor_type = create_arrow_fixed_shape_tensor_type(
                        shape=dtype._shape, dtype=pa_dtype
                    )
                arrow_types.append(tensor_type)

            else:
                try:
                    arrow_types.append(_convert_to_pa_type(dtype))
                except pa.ArrowNotImplementedError:
                    arrow_types.append(object)
                except Exception:
                    logger.exception(f"Error converting dtype {dtype} to Arrow.")
                    arrow_types.append(None)
        return arrow_types

    def __eq__(self, other):
        return (
            isinstance(other, Schema)
            and other.types == self.types
            and other.names == self.names
        )

    def __repr__(self):
        column_width = max([len(name) for name in self.names] + [len("Column")])
        padding = 2

        output = "Column"
        output += " " * ((column_width + padding) - len("Column"))
        output += "Type\n"

        output += "-" * len("Column")
        output += " " * ((column_width + padding) - len("Column"))
        output += "-" * len("Type") + "\n"

        for name, type in zip(self.names, self.types):
            output += name
            output += " " * ((column_width + padding) - len(name))
            output += f"{type}\n"

        output = output.rstrip()
        return output
