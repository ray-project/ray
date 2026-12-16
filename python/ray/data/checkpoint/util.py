import logging
import posixpath
from typing import Iterable, Optional

logger = logging.getLogger(__name__)


class PrefixTrie:
    """Trie for efficient prefix matching of filenames during recovery."""

    def __init__(self) -> None:
        self.children: dict[str, "PrefixTrie"] = {}
        self.is_end: bool = False

    def insert(self, word: str) -> None:
        node = self
        for ch in word:
            if ch not in node.children:
                node.children[ch] = PrefixTrie()
            node = node.children[ch]
        node.is_end = True

    def has_prefix_of(self, word: str, delimiters: Optional[str] = None) -> bool:
        """Return True if any inserted word is a prefix of `word`.

        If `delimiters` is given, a prefix only matches when it equals `word`
        or is immediately followed in `word` by one of `delimiters`.
        """
        node = self
        for ch in word:
            if node.is_end and (delimiters is None or ch in delimiters):
                return True
            if ch not in node.children:
                return False
            node = node.children[ch]
        return node.is_end


def build_pending_checkpoint_trie(
    file_paths: Iterable[str], pending_suffix: str
) -> PrefixTrie:
    """Build a PrefixTrie from checkpoint file paths.

    Strips the given suffix to get the data file prefix.
    """
    trie = PrefixTrie()
    for path in file_paths:
        basename = posixpath.basename(path)
        if basename.endswith(pending_suffix):
            prefix = basename[: -len(pending_suffix)]
            if prefix:
                trie.insert(prefix)
    return trie
