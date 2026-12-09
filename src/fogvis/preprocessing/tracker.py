"""Track which output file each preprocessing input produced."""

import json
from pathlib import Path


class BasicPreprocessorTracker:
    """``outputs`` maps each input image path to its output file path."""

    def __init__(self, manifest_path: Path | str | None = None) -> None:
        self.manifest_path = None if manifest_path is None else Path(manifest_path)
        self.outputs: dict[Path, Path] = {}
        self._load()

    @staticmethod
    def _parse(text: str) -> dict[Path, Path]:
        data = json.loads(text)
        if not isinstance(data, dict):
            raise ValueError("Expected a JSON object of source -> output paths")
        return {Path(source): Path(output) for source, output in data.items()}

    def to_json(self) -> str:
        data = {source.as_posix(): output.as_posix() for source, output in self.outputs.items()}
        return json.dumps(data, indent=4, sort_keys=True)

    @classmethod
    def from_json(
        cls, text: str, manifest_path: Path | str | None = None
    ) -> "BasicPreprocessorTracker":
        tracker = cls()
        tracker.outputs = cls._parse(text)
        if manifest_path is not None:
            tracker.manifest_path = Path(manifest_path)
        return tracker

    def _load(self) -> None:
        if self.manifest_path is not None and self.manifest_path.is_file():
            self.outputs = self._parse(self.manifest_path.read_text(encoding="utf-8"))

    def save(self) -> None:
        if self.manifest_path is None:
            raise RuntimeError("No manifest_path set")
        self.manifest_path.parent.mkdir(parents=True, exist_ok=True)
        self.manifest_path.write_text(self.to_json() + "\n", encoding="utf-8")

    def record(self, source: Path | str, output: Path | str) -> None:
        self.outputs[Path(source)] = Path(output)

    def output_for(self, source: Path | str) -> Path | None:
        output = self.outputs.get(Path(source))
        return output if output is not None and output.is_file() else None
