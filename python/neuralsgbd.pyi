from typing import Any, Optional, Sequence

def open(path: str) -> "Database": ...

class Database:
    def __init__(self, path: str) -> None: ...
    def __enter__(self) -> "Database": ...
    def __exit__(self, exc_type: Any = None, exc_value: Any = None, traceback: Any = None) -> bool: ...
    def path(self) -> str: ...
    def status(self) -> dict[str, Any]: ...
    def verify(self) -> dict[str, str]: ...
    def compact(self) -> dict[str, int]: ...
    def backup(self, dest: str) -> dict[str, str]: ...
    def ingest_synthetic_default(
        self, channels: int = 64, sample_rate_hz: int = 1000, seconds: int = 10
    ) -> dict[str, Any]: ...
    def ingest_array(
        self,
        session_id: str,
        data: Any,
        sample_rate_hz: float,
        channel_names: Optional[Sequence[str]] = None,
        subject_id: str = "S01",
        protocol: str = "ARRAY",
        flush_seconds: int = 4,
    ) -> dict[str, Any]: ...
    def import_file(
        self,
        path: str,
        session_id: str = "sess-imp-001",
        subject_id: str = "S001",
        protocol: str = "IMPORT",
        rate: Optional[float] = None,
        flush_seconds: int = 4,
    ) -> dict[str, Any]: ...
    def export_signal(
        self,
        session_id: str,
        dest: str,
        channels: Optional[Sequence[str]] = None,
        start_s: Optional[float] = None,
        end_s: Optional[float] = None,
    ) -> dict[str, Any]: ...
    def read_signal(
        self,
        session_id: str,
        channels: Optional[Sequence[str]] = None,
        start_s: Optional[float] = None,
        end_s: Optional[float] = None,
    ) -> dict[str, Any]: ...
    def query_windows(
        self,
        session_id: str,
        duration_s: float = 1.0,
        step_s: float = 1.0,
        max_clipping: float = 0.01,
        car: bool = False,
        exclude: Optional[Sequence[str]] = None,
        channels: Optional[Sequence[str]] = None,
        start_s: Optional[float] = None,
        end_s: Optional[float] = None,
    ) -> dict[str, Any]: ...
    def segments(self, session_id: Optional[str] = None) -> list[dict[str, Any]]: ...
    def sessions(self) -> list[dict[str, Any]]: ...
    def subjects(self) -> list[dict[str, Any]]: ...
    def assessments(self, subject_id: Optional[str] = None) -> list[dict[str, Any]]: ...
    def annotate(
        self,
        session_id: str,
        at_seconds: float,
        kind: str = "event",
        payload: Optional[str] = None,
        supersedes: Optional[str] = None,
    ) -> int: ...
    def annotations(self, session_id: str, as_of: Optional[str] = None) -> list[dict[str, Any]]: ...
    def align_sessions(
        self, primary: str, secondary: str, target_rate: Optional[float] = None
    ) -> dict[str, Any]: ...
    def split_by_subject(self, ratio_train: float = 0.8, seed: int = 42) -> dict[str, Any]: ...
    def similar_windows(
        self, session_id: str, segment_seq: int = 0, window_index: int = 0, k: int = 5
    ) -> list[dict[str, Any]]: ...
    def tail_frames(self, session_id: str, frames: int = 10) -> list[dict[str, Any]]: ...
    def register_unit(
        self,
        session: str,
        channel: str,
        area: Optional[str] = None,
        quality: Optional[float] = None,
    ) -> str: ...
    def add_spikes_seconds(self, unit_id: str, offsets_s: Sequence[float]) -> int: ...
    def add_stimulation_pulse(
        self,
        session: str,
        offset_s: float,
        channel: str,
        amplitude_ua: Optional[float] = None,
        freq_hz: Optional[float] = None,
        width_ms: Optional[float] = None,
    ) -> dict[str, Any]: ...
    def register_decoder(
        self,
        name: str,
        algorithm: str = "wiener",
        trained_on_session: str = "",
        params_json: str = "{}",
    ) -> dict[str, Any]: ...
