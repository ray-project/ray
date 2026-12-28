from abc import ABC, abstractmethod
from typing import Any, List, Tuple

from ray.data._internal.datasource_v2.interfaces.file_manifest import FileManifest
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
class SupportsContinuousListing(ABC):
    """A mix-in for indexers of a source that keeps growing, like a Kafka topic.

    A continuous read calls :meth:`list_new` again and again, each time in a new
    task, with the positions the previous call returned. The driver holds the
    positions between calls, so a retried call lists what the failed attempt
    would have listed, and read tasks get the same work on retry.
    """

    @abstractmethod
    def list_new(self, positions: Any) -> Tuple[List[FileManifest], Any]:
        """List the data that arrived after ``positions``.

        Args:
            positions: What the previous call returned, or ``None`` on the
                first call, which starts where the read's options say. Ray Data
                doesn't look inside it.

        Returns:
            One manifest per read task, and the positions to pass to the next
            call. No partitioner regroups the manifests. Both must pickle, and
            listing must not change the source.
        """
        ...
