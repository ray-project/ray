from itertools import pairwise

import pyarrow as pa


def chunked_array(values, boundaries):
    """Split an Arrow array into views, keeping empty chunks and offsets."""
    return pa.chunked_array([values[start:end] for start, end in pairwise(boundaries)])
