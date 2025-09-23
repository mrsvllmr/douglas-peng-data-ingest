"""Parses dbt manifest.json to identify nodes for anonymization."""
import json
from typing import Any

from .config import DglAnonConfig


class DglAnonParser:
    """Parses dbt manifest file to find nodes with dgl_anon meta flag."""

    def __init__(self, config: DglAnonConfig) -> None:
        """Initialize DglAnonParser.

        Args:
            config: The DglAnonConfig object.

        """
        self._config = config

    def load(self) -> dict[str, Any]:
        """Load the manifest.json file.

        Returns:
            Dictionary containing the parsed dbt manifest data.

        """
        with self._config.manifest_file_path.open() as fr:
            return json.load(fr)

    def get_anon_items(self, objects: dict[str, Any]) -> list[dict[str, Any]]:
        """Filter a dictionary of dbt objects for anonymization candidates.

        Args:
            objects: Dictionary of dbt objects (nodes or sources) from manifest.

        Returns:
            List of dbt objects that need anonymization (have dgl_anon meta and
            skip != true).

        """

        def is_anon_candidate(item: dict[str, Any]) -> bool:
            """Check if a dbt object item should be anonymized.

            Args:
                item: A dbt object dictionary (node or source).

            Returns:
                True if the item has dgl_anon metadata and skip is not true.

            """
            meta = item.get("meta")
            if not meta:
                return False
            dgl_anon_meta = meta.get("dgl_anon")
            if not dgl_anon_meta:
                return False
            # Return True if 'dgl_anon' meta exists and 'skip' is not true
            return not dgl_anon_meta.get("skip")

        return list(filter(is_anon_candidate, objects.values()))

    def parse(self) -> dict[str, list[dict[str, Any]]]:
        """Parse manifest content and return sources and nodes for anonymization."""
        content = self.load()
        sources = self.get_anon_items(content["sources"])
        nodes = self.get_anon_items(content["nodes"])
        return {"sources": sources, "nodes": nodes}
