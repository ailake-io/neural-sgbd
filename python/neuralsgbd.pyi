from typing import Any, Optional, Sequence

def open(path: str) -> "Database": ...
def evaluate_stim_safety(
    phase1_ua: float,
    phase1_us: float,
    phase2_ua: float,
    phase2_us: float,
    electrode_area_um2: float = 177.0,
) -> dict[str, Any]: ...

class SessionWriter:
    def __enter__(self) -> "SessionWriter": ...
    def __exit__(self, exc_type: Any = None, exc_value: Any = None, traceback: Any = None) -> bool: ...
    def append_samples(self, device_ts_ns: int, data: Any) -> None: ...
    def ring_snapshot(self) -> list[dict[str, Any]]: ...
    def wait_since(self, min_seq: int, timeout_ms: int = 100) -> list[dict[str, Any]]: ...
    def finish(self) -> dict[str, Any]: ...

class Database:
    def open_session(
        self,
        session_id: str,
        channel_names: Sequence[str],
        sample_rate_hz: float,
        subject_id: str = "S01",
        protocol: str = "LIVE",
        flush_seconds: int = 4,
        wal_sync_every_frames: int = 16,
    ) -> SessionWriter: ...
    def ingest_live_frame(self, session_id: str, device_ts_ns: int, data: Any) -> dict[str, Any]: ...
    def to_arrow(
        self,
        session_id: str,
        channels: Optional[Sequence[str]] = None,
        start_s: Optional[float] = None,
        end_s: Optional[float] = None,
    ) -> Any: ...
    def windows_to_arrow(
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
    ) -> Any: ...
    def to_mne(
        self,
        session_id: str,
        channels: Optional[Sequence[str]] = None,
        start_s: Optional[float] = None,
        end_s: Optional[float] = None,
        ch_types: str = "eeg",
    ) -> Any: ...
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
    def pack(self, out_path: str) -> dict[str, Any]: ...
    def backup_incremental(self, dest_dir: str) -> dict[str, Any]: ...
    def apply_retention(
        self,
        keep_sessions: Optional[int] = None,
        keep_days: Optional[int] = None,
        dry_run: bool = False,
    ) -> dict[str, Any]: ...
    def create_api_key(self, name: str, role: str = "read") -> dict[str, Any]: ...
    def audit_log(self, limit: int = 50, action: Optional[str] = None) -> list[dict[str, Any]]: ...
    def bench_codecs(
        self,
        session_id: Optional[str] = None,
        edf_path: Optional[str] = None,
    ) -> list[dict[str, Any]]: ...
    def export_bids(self, session_id: str, bids_dir: str, modality: str = "eeg") -> dict[str, Any]: ...
    def import_bids(self, bids_dir: str, flush_seconds: int = 4) -> dict[str, Any]: ...
    def export_nwb_json(self, session_id: str, out_path: str) -> dict[str, Any]: ...
    def to_nwb(self, session_id: str, out_nwb_path: str) -> str: ...
    def session_zone_map(self, session_id: str) -> dict[str, Any]: ...
    def explain_analyze(
        self,
        session_id: str,
        duration_s: float = 1.0,
        step_s: float = 1.0,
        max_clipping: float = 0.01,
        car: bool = False,
    ) -> dict[str, Any]: ...

def unpack(archive_path: str, dest_dir: str) -> dict[str, Any]: ...
def evaluate_stim_safety(
    phase1_ua: float,
    phase1_us: float,
    phase2_ua: float,
    phase2_us: float,
    electrode_area_um2: float = 177.0,
) -> dict[str, Any]: ...
