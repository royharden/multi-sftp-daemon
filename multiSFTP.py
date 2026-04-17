#!/usr/bin/env python3
# Version: 2.0.0 (2026-03-20)
"""
MultiSFTP - Single-file daemon centric SFTP upload orchestrator.
"""

import argparse
import csv
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Tuple


VERSION = "2.0.0"
DEFAULT_CONFIG_PATH = "config.json"

GB = 1024 * 1024 * 1024
MB = 1024 * 1024
QUEUE_TARGET_MIN = 2 * GB
QUEUE_TARGET_MAX = 3 * GB
LARGE_FILE_THRESHOLD = 2 * GB
MAX_FILES_PER_SESSION = 30
SESSION_SPAWN_DELAY_SECONDS = 40
RETRY_BACKOFF_SECONDS = 60
FAST_FAILURE_THRESHOLD = 5

shutdown_requested = False


def signal_handler(signum, frame):
    del signum, frame
    global shutdown_requested
    shutdown_requested = True
    print("\n[!] Shutdown requested. Cleaning up...")


def format_size(size_bytes: int) -> str:
    size = float(size_bytes)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if size < 1024.0:
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} PB"


def format_duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        minutes = int(seconds // 60)
        remainder = int(seconds % 60)
        return f"{minutes}m {remainder}s"
    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    return f"{hours}h {minutes}m"


def escape_url(value: str) -> str:
    replacements = {
        "%": "%25",
        " ": "%20",
        "@": "%40",
        ":": "%3A",
        "/": "%2F",
        "?": "%3F",
        "#": "%23",
        "&": "%26",
        "=": "%3D",
        "{": "%7B",
        "}": "%7D",
        "'": "%27",
        '"': "%22",
        "*": "%2A",
        "!": "%21",
        "$": "%24",
        "(": "%28",
        ")": "%29",
        "+": "%2B",
        ",": "%2C",
        ";": "%3B",
        "[": "%5B",
        "]": "%5D",
        "\\": "%5C",
        "|": "%7C",
        "^": "%5E",
        "`": "%60",
    }
    result = value
    for char, encoded in replacements.items():
        result = result.replace(char, encoded)
    return result


class FileStatus:
    PENDING = "pending"
    QUEUED = "queued"
    UPLOADING = "uploading"
    COMPLETE = "complete"
    FAILED = "failed"
    VERIFIED = "verified"
    SKIP = "skip"


class DeleteFlag:
    KEEP = "keep"
    MARK_FOR_DELETION = "mark_for_deletion"


@dataclass
class SFTPConfig:
    host: str = "sftp.mas.barracudanetworks.com"
    port: int = 22
    username: str = "your_username"
    password: str = "your_password"
    private_key_path: Optional[str] = None
    remote_path: str = "/imports"
    hostkey_fingerprint: str = ""
    keepalive_interval_seconds: int = 40
    ping_type: int = 1
    connection_timeout_seconds: int = 180
    send_buffer: int = 0

    @classmethod
    def from_dict(cls, data: dict) -> "SFTPConfig":
        config = cls()
        config.host = data.get("host", config.host)
        config.port = int(data.get("port", config.port))
        config.username = data.get("username", config.username)
        config.password = data.get("password", config.password)
        config.private_key_path = data.get("private_key_path", config.private_key_path)
        config.remote_path = data.get("remote_path", config.remote_path)
        config.hostkey_fingerprint = data.get(
            "hostkey_fingerprint", config.hostkey_fingerprint
        )
        config.keepalive_interval_seconds = int(
            data.get("keepalive_interval_seconds", config.keepalive_interval_seconds)
        )
        config.ping_type = int(data.get("ping_type", config.ping_type))
        config.connection_timeout_seconds = int(
            data.get("connection_timeout_seconds", config.connection_timeout_seconds)
        )
        config.send_buffer = int(data.get("send_buffer", config.send_buffer))
        return config

    def validate_credentials(self) -> Tuple[bool, str]:
        if not self.host.strip():
            return False, "SFTP host is required"
        if not self.username.strip() or self.username == "your_username":
            return False, "SFTP username must be set in config.json or via defaults"
        if not self.password and not self.private_key_path:
            return False, "Either password or private key is required"
        if self.password == "your_password" and not self.private_key_path:
            return False, "SFTP password must be updated from the placeholder value"
        if not self.remote_path.strip():
            return False, "Remote upload path is required"
        return True, "Configuration valid"


@dataclass
class OperationalConfig:
    pst_source_folder: str = r"C:\PST_Files"
    working_directory: str = r"C:\MultiSFTP"
    winscp_path: str = r"C:\Program Files (x86)\WinSCP\WinSCP.com"
    session_count: int = 20
    max_retries: int = 3
    retry_delay_seconds: int = 30
    scan_interval_seconds: int = 60
    file_pattern: str = "*.pst"
    log_retention_days: int = 30
    resume_support: bool = True
    transfer_timeout_seconds: int = 3600
    reconnect_timeout_seconds: int = 120

    @classmethod
    def from_dict(cls, data: dict) -> "OperationalConfig":
        config = cls()
        config.pst_source_folder = data.get("pst_source_folder", config.pst_source_folder)
        config.working_directory = data.get("working_directory", config.working_directory)
        config.winscp_path = data.get("winscp_path", config.winscp_path)
        config.session_count = int(data.get("session_count", config.session_count))
        config.max_retries = int(data.get("max_retries", config.max_retries))
        config.retry_delay_seconds = int(
            data.get("retry_delay_seconds", config.retry_delay_seconds)
        )
        config.scan_interval_seconds = int(
            data.get("scan_interval_seconds", config.scan_interval_seconds)
        )
        config.file_pattern = data.get("file_pattern", config.file_pattern)
        config.log_retention_days = int(
            data.get("log_retention_days", config.log_retention_days)
        )
        config.resume_support = bool(data.get("resume_support", config.resume_support))
        config.transfer_timeout_seconds = int(
            data.get("transfer_timeout_seconds", config.transfer_timeout_seconds)
        )
        config.reconnect_timeout_seconds = int(
            data.get("reconnect_timeout_seconds", config.reconnect_timeout_seconds)
        )
        return config

    def validate_common(self) -> Tuple[bool, str]:
        if not self.working_directory.strip():
            return False, "Working directory is required"
        if self.session_count < 1 or self.session_count > 50:
            return False, "Session count must be between 1 and 50"
        return True, "Configuration valid"

    def validate_for_daemon(self) -> Tuple[bool, str]:
        valid, message = self.validate_common()
        if not valid:
            return valid, message
        if not self.pst_source_folder.strip():
            return False, "PST source folder is required"
        if not os.path.isdir(self.pst_source_folder):
            return False, f"PST source folder does not exist: {self.pst_source_folder}"
        if not os.path.isfile(self.winscp_path):
            return False, f"WinSCP not found at: {self.winscp_path}"
        return True, "Configuration valid"

    def validate_for_connection_test(self) -> Tuple[bool, str]:
        valid, message = self.validate_common()
        if not valid:
            return valid, message
        if not os.path.isfile(self.winscp_path):
            return False, f"WinSCP not found at: {self.winscp_path}"
        return True, "Configuration valid"


@dataclass
class AppConfig:
    sftp: SFTPConfig = field(default_factory=SFTPConfig)
    operational: OperationalConfig = field(default_factory=OperationalConfig)

    @classmethod
    def load(cls, filepath: str) -> "AppConfig":
        config = cls()
        if not os.path.exists(filepath):
            return config

        with open(filepath, "r", encoding="utf-8") as handle:
            data = json.load(handle)

        config.sftp = SFTPConfig.from_dict(data.get("sftp", {}))
        config.operational = OperationalConfig.from_dict(data.get("operational", {}))
        return config

    def save(self, filepath: str) -> None:
        with open(filepath, "w", encoding="utf-8") as handle:
            json.dump(
                {"sftp": asdict(self.sftp), "operational": asdict(self.operational)},
                handle,
                indent=2,
            )

    def validate_for_daemon(self) -> Tuple[bool, str]:
        valid, message = self.sftp.validate_credentials()
        if not valid:
            return False, f"SFTP config error: {message}"
        valid, message = self.operational.validate_for_daemon()
        if not valid:
            return False, f"Operational config error: {message}"
        return True, "Configuration valid"

    def validate_for_connection_test(self) -> Tuple[bool, str]:
        valid, message = self.sftp.validate_credentials()
        if not valid:
            return False, f"SFTP config error: {message}"
        valid, message = self.operational.validate_for_connection_test()
        if not valid:
            return False, f"Operational config error: {message}"
        return True, "Configuration valid"

    def validate_for_status(self) -> Tuple[bool, str]:
        valid, message = self.operational.validate_common()
        if not valid:
            return False, f"Operational config error: {message}"
        return True, "Configuration valid"


def create_default_config(filepath: str) -> AppConfig:
    config = AppConfig()
    config.save(filepath)
    return config


class EventType(Enum):
    STARTUP = "STARTUP"
    SHUTDOWN = "SHUTDOWN"
    FILE_DISCOVERED = "FILE_DISCOVERED"
    FILE_REMOVED = "FILE_REMOVED"
    BATCH_ASSIGNED = "BATCH_ASSIGNED"
    SESSION_LAUNCHED = "SESSION_LAUNCHED"
    SESSION_COMPLETED = "SESSION_COMPLETED"
    SESSION_FAILED = "SESSION_FAILED"
    STATUS_CHANGE = "STATUS_CHANGE"
    UPLOAD_RETRYING = "UPLOAD_RETRYING"
    VERIFICATION_SUCCESS = "VERIFICATION_SUCCESS"
    MARKED_FOR_DELETION = "MARKED_FOR_DELETION"
    ERROR = "ERROR"
    WARNING = "WARNING"
    INFO = "INFO"
    CONFIG_LOADED = "CONFIG_LOADED"
    SCAN_STARTED = "SCAN_STARTED"
    SCAN_COMPLETED = "SCAN_COMPLETED"


class OperationalLogger:
    def __init__(self, working_directory: str, log_filename: str = "multiSFTP_operations.log"):
        self.working_directory = Path(working_directory)
        self.log_filepath = self.working_directory / log_filename
        self.working_directory.mkdir(parents=True, exist_ok=True)

        self.logger = logging.getLogger("MultiSFTP_Operations")
        self.logger.setLevel(logging.DEBUG)
        self.logger.handlers.clear()

        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        file_handler = logging.FileHandler(self.log_filepath, mode="a", encoding="utf-8")
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)
        self.logger.addHandler(file_handler)

        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(formatter)
        self.logger.addHandler(console_handler)

    def _format_event(
        self, event_type: EventType, message: str, details: Optional[dict] = None
    ) -> str:
        formatted = f"[{event_type.value}] {message}"
        if details:
            formatted += " | " + " | ".join(f"{key}={value}" for key, value in details.items())
        return formatted

    def log_startup(self, version: str = VERSION) -> None:
        self.logger.info(
            self._format_event(
                EventType.STARTUP,
                "MultiSFTP Orchestrator started",
                {"version": version, "pid": os.getpid()},
            )
        )

    def log_shutdown(self, reason: str = "Normal shutdown") -> None:
        self.logger.info(
            self._format_event(
                EventType.SHUTDOWN,
                "MultiSFTP Orchestrator stopped",
                {"reason": reason},
            )
        )

    def log_config_loaded(self, config_path: str, session_count: int) -> None:
        self.logger.info(
            self._format_event(
                EventType.CONFIG_LOADED,
                "Configuration loaded",
                {"config_file": config_path, "session_count": session_count},
            )
        )

    def log_file_discovered(self, filename: str, size_bytes: int) -> None:
        self.logger.info(
            self._format_event(
                EventType.FILE_DISCOVERED,
                f"New PST file discovered: {filename}",
                {"size_mb": f"{size_bytes / MB:.2f}"},
            )
        )

    def log_file_removed(self, filename: str, reason: str) -> None:
        self.logger.info(
            self._format_event(
                EventType.FILE_REMOVED,
                f"File removed from tracking: {filename}",
                {"reason": reason},
            )
        )

    def log_batch_assigned(self, filename: str, session_number: int, batch_id: str) -> None:
        self.logger.info(
            self._format_event(
                EventType.BATCH_ASSIGNED,
                "File assigned to batch",
                {"filename": filename, "session": session_number, "batch_id": batch_id},
            )
        )

    def log_session_launched(self, session_number: int, file_count: int, script_path: str) -> None:
        self.logger.info(
            self._format_event(
                EventType.SESSION_LAUNCHED,
                f"SFTP Session {session_number:03d} launched",
                {"files": file_count, "script": script_path},
            )
        )

    def log_status_change(self, filename: str, old_status: str, new_status: str) -> None:
        self.logger.info(
            self._format_event(
                EventType.STATUS_CHANGE,
                f"Status changed: {filename}",
                {"from": old_status, "to": new_status},
            )
        )

    def log_upload_retrying(self, filename: str, attempt: int, max_attempts: int) -> None:
        self.logger.warning(
            self._format_event(
                EventType.UPLOAD_RETRYING,
                f"Retrying upload: {filename}",
                {"attempt": attempt, "max_attempts": max_attempts},
            )
        )

    def log_verification_success(self, filename: str, remote_path: str) -> None:
        self.logger.info(
            self._format_event(
                EventType.VERIFICATION_SUCCESS,
                f"Remote file verified: {filename}",
                {"remote_path": remote_path},
            )
        )

    def log_marked_for_deletion(self, filename: str) -> None:
        self.logger.info(
            self._format_event(
                EventType.MARKED_FOR_DELETION,
                f"File marked safe for deletion: {filename}",
            )
        )

    def log_scan_started(self, source_folder: str) -> None:
        self.logger.debug(
            self._format_event(
                EventType.SCAN_STARTED,
                "Folder scan started",
                {"folder": source_folder},
            )
        )

    def log_scan_completed(self, new_files: int, total_files: int) -> None:
        self.logger.info(
            self._format_event(
                EventType.SCAN_COMPLETED,
                "Folder scan completed",
                {"new_files": new_files, "total_tracked": total_files},
            )
        )

    def log_error(self, message: str, exception: Optional[Exception] = None) -> None:
        details = None
        if exception is not None:
            details = {
                "exception_type": type(exception).__name__,
                "exception_msg": str(exception),
            }
        self.logger.error(self._format_event(EventType.ERROR, message, details))

    def log_warning(self, message: str, details: Optional[dict] = None) -> None:
        self.logger.warning(self._format_event(EventType.WARNING, message, details))

    def log_info(self, message: str, details: Optional[dict] = None) -> None:
        self.logger.info(self._format_event(EventType.INFO, message, details))


_operational_logger: Optional[OperationalLogger] = None


def initialize_logger(working_directory: str) -> OperationalLogger:
    global _operational_logger
    _operational_logger = OperationalLogger(working_directory)
    return _operational_logger


def get_logger(working_directory: Optional[str] = None) -> OperationalLogger:
    global _operational_logger
    if _operational_logger is None:
        if working_directory is None:
            raise ValueError("working_directory required for first logger initialization")
        _operational_logger = OperationalLogger(working_directory)
    return _operational_logger


@dataclass
class TrackedFile:
    filename: str
    filepath: str
    size_bytes: int
    session_number: Optional[int] = None
    batch_id: Optional[str] = None
    status: str = FileStatus.PENDING
    delete_flag: str = DeleteFlag.KEEP
    retry_count: int = 0
    last_error: str = ""
    discovered_at: str = ""
    started_at: str = ""
    completed_at: str = ""
    verified_at: str = ""
    remote_path: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "TrackedFile":
        data = dict(data)
        data["size_bytes"] = int(data.get("size_bytes", 0))
        data["session_number"] = int(data["session_number"]) if data.get("session_number") else None
        data["retry_count"] = int(data.get("retry_count", 0))
        return cls(**data)


class TrackingManager:
    HEADERS = [
        "filename",
        "filepath",
        "size_bytes",
        "session_number",
        "batch_id",
        "status",
        "delete_flag",
        "retry_count",
        "last_error",
        "discovered_at",
        "started_at",
        "completed_at",
        "verified_at",
        "remote_path",
    ]

    def __init__(self, working_directory: str, tracking_filename: str = "upload_tracking.csv"):
        self.working_directory = Path(working_directory)
        self.tracking_filepath = self.working_directory / tracking_filename
        self._lock = threading.RLock()
        self._files: Dict[str, TrackedFile] = {}
        self.working_directory.mkdir(parents=True, exist_ok=True)
        self._load_or_create()

    def _load_or_create(self) -> None:
        if self.tracking_filepath.exists():
            self._load_from_file()
        else:
            self._save_to_file()

    def _load_from_file(self) -> None:
        with self._lock:
            self._files.clear()
            try:
                with open(self.tracking_filepath, "r", newline="", encoding="utf-8") as handle:
                    reader = csv.DictReader(handle)
                    for row in reader:
                        tracked_file = TrackedFile.from_dict(row)
                        self._files[tracked_file.filepath] = tracked_file
            except Exception as exc:
                get_logger().log_error(f"Failed to load tracking file: {exc}", exc)
                raise

    def _save_to_file(self) -> None:
        with self._lock:
            try:
                with open(self.tracking_filepath, "w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=self.HEADERS)
                    writer.writeheader()
                    for tracked_file in self._files.values():
                        writer.writerow(tracked_file.to_dict())
            except Exception as exc:
                get_logger().log_error(f"Failed to save tracking file: {exc}", exc)
                raise

    def add_file(self, filepath: str, size_bytes: int) -> Optional[TrackedFile]:
        with self._lock:
            if filepath in self._files:
                return None

            tracked_file = TrackedFile(
                filename=os.path.basename(filepath),
                filepath=filepath,
                size_bytes=size_bytes,
                discovered_at=datetime.now().isoformat(),
            )
            self._files[filepath] = tracked_file
            self._save_to_file()
            get_logger().log_file_discovered(tracked_file.filename, size_bytes)
            return tracked_file

    def get_file(self, filepath: str) -> Optional[TrackedFile]:
        with self._lock:
            return self._files.get(filepath)

    def get_files_by_status(self, status: str) -> List[TrackedFile]:
        with self._lock:
            return [tracked_file for tracked_file in self._files.values() if tracked_file.status == status]

    def get_failed_files(self, max_retries: int) -> List[TrackedFile]:
        with self._lock:
            return [
                tracked_file
                for tracked_file in self._files.values()
                if tracked_file.status == FileStatus.FAILED and tracked_file.retry_count < max_retries
            ]

    def get_files_marked_for_deletion(self) -> List[TrackedFile]:
        with self._lock:
            return [
                tracked_file
                for tracked_file in self._files.values()
                if tracked_file.delete_flag == DeleteFlag.MARK_FOR_DELETION
            ]

    def update_status(self, filepath: str, new_status: str, error_message: str = "") -> bool:
        with self._lock:
            tracked_file = self._files.get(filepath)
            if tracked_file is None:
                return False

            old_status = tracked_file.status
            tracked_file.status = new_status
            now = datetime.now().isoformat()

            if new_status == FileStatus.UPLOADING:
                tracked_file.started_at = now
            elif new_status in (FileStatus.COMPLETE, FileStatus.VERIFIED):
                tracked_file.completed_at = now
            elif new_status == FileStatus.FAILED:
                tracked_file.last_error = error_message
                tracked_file.retry_count += 1

            self._save_to_file()
            get_logger().log_status_change(tracked_file.filename, old_status, new_status)
            return True

    def assign_to_batch(self, filepath: str, session_number: int, batch_id: str) -> bool:
        with self._lock:
            tracked_file = self._files.get(filepath)
            if tracked_file is None:
                return False

            tracked_file.session_number = session_number
            tracked_file.batch_id = batch_id
            tracked_file.status = FileStatus.QUEUED
            self._save_to_file()
            get_logger().log_batch_assigned(tracked_file.filename, session_number, batch_id)
            return True

    def set_verified(self, filepath: str, remote_path: str) -> bool:
        with self._lock:
            tracked_file = self._files.get(filepath)
            if tracked_file is None:
                return False

            tracked_file.status = FileStatus.VERIFIED
            tracked_file.remote_path = remote_path
            tracked_file.verified_at = datetime.now().isoformat()
            self._save_to_file()
            get_logger().log_verification_success(tracked_file.filename, remote_path)
            return True

    def mark_for_deletion(self, filepath: str) -> bool:
        with self._lock:
            tracked_file = self._files.get(filepath)
            if tracked_file is None:
                return False
            if tracked_file.status != FileStatus.VERIFIED:
                get_logger().log_warning(
                    f"Cannot mark {tracked_file.filename} for deletion - not verified",
                    {"current_status": tracked_file.status},
                )
                return False

            tracked_file.delete_flag = DeleteFlag.MARK_FOR_DELETION
            self._save_to_file()
            get_logger().log_marked_for_deletion(tracked_file.filename)
            return True

    def reset_file_for_retry(self, filepath: str) -> bool:
        with self._lock:
            tracked_file = self._files.get(filepath)
            if tracked_file is None or tracked_file.status != FileStatus.FAILED:
                return False

            tracked_file.status = FileStatus.PENDING
            tracked_file.session_number = None
            tracked_file.batch_id = None
            tracked_file.started_at = ""
            tracked_file.last_error = ""
            self._save_to_file()
            get_logger().log_upload_retrying(tracked_file.filename, tracked_file.retry_count, 3)
            return True

    def get_summary(self) -> Dict[str, int]:
        with self._lock:
            files = list(self._files.values())
            return {
                "total_files": len(files),
                "pending": sum(1 for f in files if f.status == FileStatus.PENDING),
                "queued": sum(1 for f in files if f.status == FileStatus.QUEUED),
                "uploading": sum(1 for f in files if f.status == FileStatus.UPLOADING),
                "complete": sum(1 for f in files if f.status == FileStatus.COMPLETE),
                "verified": sum(1 for f in files if f.status == FileStatus.VERIFIED),
                "failed": sum(1 for f in files if f.status == FileStatus.FAILED),
                "skip": sum(1 for f in files if f.status == FileStatus.SKIP),
                "marked_for_deletion": sum(
                    1 for f in files if f.delete_flag == DeleteFlag.MARK_FOR_DELETION
                ),
                "total_size_bytes": sum(f.size_bytes for f in files),
                "uploaded_size_bytes": sum(
                    f.size_bytes
                    for f in files
                    if f.status in (FileStatus.COMPLETE, FileStatus.VERIFIED)
                ),
            }


class SessionState(Enum):
    PENDING = "pending"
    STARTING = "starting"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class ErrorCategory(Enum):
    UNKNOWN = "unknown"
    AUTH_FAILURE = "auth_failure"
    CONNECTION_REFUSED = "connection_refused"
    HOST_KEY_MISMATCH = "host_key_mismatch"
    PERMISSION_DENIED = "permission_denied"
    DISK_FULL = "disk_full"
    FILE_NOT_FOUND = "file_not_found"
    NETWORK_ERROR = "network_error"
    TIMEOUT = "timeout"
    TRANSFER_ERROR = "transfer_error"


@dataclass
class MicroSession:
    session_id: str
    session_number: int
    files: List[TrackedFile]
    total_size_bytes: int = 0
    script_path: str = ""
    wrapper_path: str = ""
    log_path: str = ""
    state: SessionState = SessionState.PENDING
    process: Optional[subprocess.Popen] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    exit_code: Optional[int] = None
    error_category: ErrorCategory = ErrorCategory.UNKNOWN
    error_message: str = ""

    def __post_init__(self) -> None:
        self.total_size_bytes = sum(tracked_file.size_bytes for tracked_file in self.files)


class DebugLogger:
    def __init__(self, working_dir: Path):
        self.log_path = working_dir / "daemon_debug.log"
        self.lock = threading.Lock()
        self._write_header()

    def _write_header(self) -> None:
        with self.lock:
            with open(self.log_path, "a", encoding="utf-8") as handle:
                handle.write("\n" + "=" * 80 + "\n")
                handle.write(f"DAEMON STARTED: {datetime.now().isoformat()}\n")
                handle.write("=" * 80 + "\n\n")

    def _log(
        self, level: str, category: str, message: str, details: Optional[dict] = None
    ) -> None:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        entry = f"[{timestamp}] [{level:5}] [{category:15}] {message}"
        if details:
            entry += " | " + " | ".join(f"{key}={value}" for key, value in details.items())

        with self.lock:
            with open(self.log_path, "a", encoding="utf-8") as handle:
                handle.write(entry + "\n")
            if level in ("ERROR", "WARN"):
                print(f"\n{entry}")

    def debug(self, category: str, message: str, details: Optional[dict] = None) -> None:
        self._log("DEBUG", category, message, details)

    def info(self, category: str, message: str, details: Optional[dict] = None) -> None:
        self._log("INFO", category, message, details)

    def warn(self, category: str, message: str, details: Optional[dict] = None) -> None:
        self._log("WARN", category, message, details)

    def error(
        self,
        category: str,
        message: str,
        details: Optional[dict] = None,
        exception: Optional[Exception] = None,
    ) -> None:
        if exception is not None:
            details = details or {}
            details["exception"] = str(exception)
            details["traceback"] = traceback.format_exc().replace("\n", " | ")
        self._log("ERROR", category, message, details)

    def session_event(self, session_number: int, event: str, details: Optional[dict] = None) -> None:
        self._log("INFO", f"SESSION-{session_number:03d}", event, details)

    def file_event(self, filename: str, event: str, details: Optional[dict] = None) -> None:
        short_name = filename[:40] + "..." if len(filename) > 43 else filename
        self._log("DEBUG", "FILE", f"{short_name}: {event}", details)


class DaemonOrchestrator:
    def __init__(self, config: AppConfig):
        self.config = config
        self.sftp_config = config.sftp
        self.op_config = config.operational
        self.working_dir = Path(self.op_config.working_directory)
        self.scripts_dir = self.working_dir / "scripts"
        self.logs_dir = self.working_dir / "session_logs"
        self.scripts_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)

        self.debug = DebugLogger(self.working_dir)
        self.tracking_manager = TrackingManager(str(self.working_dir))
        self.max_sessions = self.op_config.session_count
        self.active_sessions: Dict[int, MicroSession] = {}
        self.session_lock = threading.Lock()
        self.running = False
        self.shutdown_requested = False
        self.scan_interval = self.op_config.scan_interval_seconds
        self.last_spawn_time = 0.0
        self.failed_file_retry_times: Dict[str, float] = {}
        self.stats = {
            "total_uploaded": 0,
            "total_failed": 0,
            "total_bytes_uploaded": 0,
            "sessions_completed": 0,
            "sessions_failed": 0,
            "start_time": None,
            "errors_by_category": {},
        }

        self.debug.info(
            "STARTUP",
            "Daemon orchestrator initialized",
            {
                "working_dir": str(self.working_dir),
                "max_sessions": self.max_sessions,
                "scan_interval_seconds": self.scan_interval,
            },
        )

    def _format_size(self, size_bytes: int) -> str:
        return format_size(size_bytes)

    def _build_connection_string(self) -> str:
        parts = ["sftp://", escape_url(self.sftp_config.username)]
        if self.sftp_config.password and not self.sftp_config.private_key_path:
            parts.append(f":{escape_url(self.sftp_config.password)}")
        parts.append(f"@{self.sftp_config.host}")
        if self.sftp_config.port != 22:
            parts.append(f":{self.sftp_config.port}")
        parts.append("/")

        options = []
        if self.sftp_config.hostkey_fingerprint:
            options.append(f'-hostkey="{self.sftp_config.hostkey_fingerprint}"')
        if self.sftp_config.private_key_path:
            options.append(f'-privatekey="{self.sftp_config.private_key_path}"')
        options.append(f"-timeout={self.sftp_config.connection_timeout_seconds}")
        options.append(
            "-rawsettings "
            f"PingInterval={self.sftp_config.keepalive_interval_seconds} "
            f"PingType={self.sftp_config.ping_type} "
            f"SendBuf={self.sftp_config.send_buffer}"
        )

        connection = "".join(parts)
        if options:
            connection = f"{connection} {' '.join(options)}"
        return connection

    def _build_queue(self, pending_files: List[TrackedFile]) -> List[List[TrackedFile]]:
        if not pending_files:
            return []

        queues: List[List[TrackedFile]] = []
        sorted_files = sorted(pending_files, key=lambda tracked_file: tracked_file.size_bytes, reverse=True)
        remaining: List[TrackedFile] = []

        for tracked_file in sorted_files:
            if tracked_file.size_bytes > LARGE_FILE_THRESHOLD:
                queues.append([tracked_file])
                self.debug.debug(
                    "QUEUE",
                    f"Large file gets its own session: {tracked_file.filename}",
                    {"size": self._format_size(tracked_file.size_bytes)},
                )
            else:
                remaining.append(tracked_file)

        current_queue: List[TrackedFile] = []
        current_size = 0
        for tracked_file in remaining:
            would_exceed_size = current_size + tracked_file.size_bytes > QUEUE_TARGET_MAX
            would_exceed_count = len(current_queue) >= MAX_FILES_PER_SESSION

            if would_exceed_size or would_exceed_count:
                if current_queue:
                    queues.append(current_queue)
                    self.debug.debug(
                        "QUEUE",
                        "Queue packed",
                        {"files": len(current_queue), "size": self._format_size(current_size)},
                    )
                current_queue = [tracked_file]
                current_size = tracked_file.size_bytes
            else:
                current_queue.append(tracked_file)
                current_size += tracked_file.size_bytes
                if current_size >= QUEUE_TARGET_MIN and len(remaining) > len(current_queue):
                    queues.append(current_queue)
                    self.debug.debug(
                        "QUEUE",
                        "Queue hit target size",
                        {"files": len(current_queue), "size": self._format_size(current_size)},
                    )
                    current_queue = []
                    current_size = 0

        if current_queue:
            queues.append(current_queue)
            self.debug.debug(
                "QUEUE",
                "Final queue",
                {"files": len(current_queue), "size": self._format_size(current_size)},
            )

        return queues

    def _generate_session_script(self, session: MicroSession) -> str:
        script_path = self.scripts_dir / f"session_{session.session_number:03d}.txt"
        lines = [
            f"# Session {session.session_number:03d}",
            f"# Session ID: {session.session_id}",
            f"# Files: {len(session.files)}",
            f"# Total Size: {self._format_size(session.total_size_bytes)}",
            f"# Generated: {datetime.now().isoformat()}",
            "",
            "option batch abort",
            "option confirm off",
            "option transfer binary",
            f"option reconnecttime {self.op_config.reconnect_timeout_seconds}",
            "",
            f"open {self._build_connection_string()}",
            "",
            f'cd "{self.sftp_config.remote_path}"',
            "",
        ]

        for tracked_file in session.files:
            local_path = tracked_file.filepath.replace('"', '""')
            lines.extend(
                [
                    f"# File: {tracked_file.filename}",
                    f"# Size: {self._format_size(tracked_file.size_bytes)}",
                    f'put "{local_path}" "{tracked_file.filename}"',
                    "",
                ]
            )

        lines.extend(["close", "", "exit"])
        with open(script_path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(lines))
        return str(script_path)

    def _generate_session_wrapper(self, session: MicroSession) -> str:
        wrapper_path = self.scripts_dir / f"run_session_{session.session_number:03d}.bat"
        log_path = self.logs_dir / f"session_{session.session_number:03d}.log"
        stderr_path = self.logs_dir / f"session_{session.session_number:03d}_stderr.txt"
        complete_marker = self.scripts_dir / f"session_{session.session_number:03d}_complete.marker"
        failed_marker = self.scripts_dir / f"session_{session.session_number:03d}_failed.marker"
        session.log_path = str(log_path)

        lines = [
            "@echo off",
            "setlocal enabledelayedexpansion",
            f'title SFTP Session {session.session_number:03d} - {len(session.files)} files',
            "",
            f'set "WINSCP_PATH={self.op_config.winscp_path}"',
            f'set "SCRIPT_PATH={session.script_path}"',
            f'set "LOG_PATH={log_path}"',
            f'set "STDERR_PATH={stderr_path}"',
            f'set "COMPLETE_MARKER={complete_marker}"',
            f'set "FAILED_MARKER={failed_marker}"',
            "",
            "echo ========================================",
            f"echo SFTP Session {session.session_number:03d}",
            f"echo Files: {len(session.files)}",
            f"echo Size: {self._format_size(session.total_size_bytes)}",
            "echo Started: %date% %time%",
            "echo ========================================",
            "",
            "echo Checking WinSCP path...",
            'if not exist "!WINSCP_PATH!" goto :winscp_not_found',
            'echo WinSCP found: !WINSCP_PATH!',
            "",
            "echo Checking script path...",
            'if not exist "!SCRIPT_PATH!" goto :script_not_found',
            'echo Script found: !SCRIPT_PATH!',
            "",
            'if exist "!COMPLETE_MARKER!" del "!COMPLETE_MARKER!"',
            'if exist "!FAILED_MARKER!" del "!FAILED_MARKER!"',
            'if exist "!STDERR_PATH!" del "!STDERR_PATH!"',
            "",
            "echo.",
            "echo Running WinSCP at %time%...",
            "echo.",
            '"!WINSCP_PATH!" /log="!LOG_PATH!" /loglevel=0 /script="!SCRIPT_PATH!" 2> "!STDERR_PATH!"',
            "",
            "set WINSCP_EXIT=%ERRORLEVEL%",
            "echo WinSCP finished at %time% with exit code: %WINSCP_EXIT%",
            "",
            "if %WINSCP_EXIT% EQU 0 goto :success",
            "goto :failed",
            "",
            ":winscp_not_found",
            'echo ERROR: WinSCP not found at: !WINSCP_PATH!',
            'echo FAILED exitcode=404 winscp_not_found > "!FAILED_MARKER!"',
            "pause",
            "exit /b 404",
            "",
            ":script_not_found",
            'echo ERROR: Script not found at: !SCRIPT_PATH!',
            'echo FAILED exitcode=405 script_not_found > "!FAILED_MARKER!"',
            "pause",
            "exit /b 405",
            "",
            ":success",
            "echo.",
            "echo ========================================",
            "echo SUCCESS - All files uploaded",
            "echo Completed: %date% %time%",
            "echo ========================================",
            'echo SUCCESS > "!COMPLETE_MARKER!"',
            "exit /b 0",
            "",
            ":failed",
            "echo.",
            "echo ========================================",
            "echo FAILED - Exit code: %WINSCP_EXIT%",
            "echo Failed: %date% %time%",
            "echo ========================================",
            "echo.",
            'if not exist "!LOG_PATH!" goto :no_log',
            "echo === Last 20 lines of WinSCP log: ===",
            'powershell -Command "Get-Content -Path \'!LOG_PATH!\' -Tail 20"',
            "goto :check_stderr",
            "",
            ":no_log",
            'echo WARNING: No WinSCP log file created at !LOG_PATH!',
            "echo This usually means WinSCP failed to start or parse the script.",
            "",
            ":check_stderr",
            'if not exist "!STDERR_PATH!" goto :write_marker',
            "echo.",
            "echo === WinSCP stderr output: ===",
            'type "!STDERR_PATH!"',
            "",
            ":write_marker",
            "echo.",
            'echo FAILED exitcode=%WINSCP_EXIT% > "!FAILED_MARKER!"',
            "echo.",
            "echo Press any key to close this window...",
            "pause > nul",
            "exit /b %WINSCP_EXIT%",
        ]

        with open(wrapper_path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(lines))
        return str(wrapper_path)

    def _get_active_session_count(self) -> int:
        with self.session_lock:
            return len(self.active_sessions)

    def _get_available_slot(self) -> Optional[int]:
        with self.session_lock:
            used_slots = set(self.active_sessions.keys())
            for slot in range(1, self.max_sessions + 1):
                if slot not in used_slots:
                    return slot
        return None

    def _spawn_session(self, files: List[TrackedFile]) -> Optional[MicroSession]:
        slot = self._get_available_slot()
        if slot is None:
            self.debug.warn("SESSION", "No available slots for new session")
            return None

        session = MicroSession(
            session_id=f"sess_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}",
            session_number=slot,
            files=files,
        )
        self.debug.session_event(
            slot,
            "Creating session",
            {
                "files": len(files),
                "size": self._format_size(session.total_size_bytes),
                "session_id": session.session_id,
            },
        )

        session.script_path = self._generate_session_script(session)
        session.wrapper_path = self._generate_session_wrapper(session)

        for tracked_file in files:
            self.tracking_manager.assign_to_batch(tracked_file.filepath, slot, session.session_id)
            self.tracking_manager.update_status(tracked_file.filepath, FileStatus.UPLOADING)

        try:
            session.state = SessionState.STARTING
            command = f'start "SFTP Session {slot:03d}" /MIN cmd /c "{session.wrapper_path}"'
            process = subprocess.Popen(
                command,
                shell=True,
                cwd=str(self.scripts_dir),
                creationflags=subprocess.CREATE_NEW_CONSOLE if os.name == "nt" else 0,
            )
            session.process = process
            session.state = SessionState.RUNNING
            session.started_at = datetime.now()

            with self.session_lock:
                self.active_sessions[slot] = session

            get_logger().log_session_launched(slot, len(files), session.script_path)
            self.debug.session_event(
                slot,
                "Session launched successfully",
                {"pid": process.pid if process is not None else "N/A"},
            )
            return session
        except Exception as exc:
            self.debug.error("SESSION", f"Failed to spawn session {slot}", exception=exc)
            for tracked_file in files:
                self.tracking_manager.update_status(tracked_file.filepath, FileStatus.PENDING)
            return None

    def _classify_error(self, session: MicroSession) -> Tuple[ErrorCategory, str]:
        failed_marker = self.scripts_dir / f"session_{session.session_number:03d}_failed.marker"
        log_content = ""
        stderr_content = ""

        try:
            if failed_marker.exists():
                marker_content = failed_marker.read_text(encoding="utf-8", errors="replace").lower()
                if "winscp_not_found" in marker_content:
                    return ErrorCategory.UNKNOWN, f"WinSCP not found at {self.op_config.winscp_path}"
                if "script_not_found" in marker_content:
                    return ErrorCategory.UNKNOWN, "Script file not found"
        except Exception:
            pass

        try:
            if session.log_path and os.path.exists(session.log_path):
                with open(session.log_path, "r", encoding="utf-8", errors="replace") as handle:
                    log_content = handle.read().lower()
        except Exception as exc:
            self.debug.error("ERROR_CLASSIFY", "Failed to read WinSCP log", exception=exc)

        stderr_path = self.logs_dir / f"session_{session.session_number:03d}_stderr.txt"
        try:
            if stderr_path.exists():
                with open(stderr_path, "r", encoding="utf-8", errors="replace") as handle:
                    stderr_content = handle.read()
        except Exception:
            pass

        all_content = (log_content + " " + stderr_content).lower()
        if not log_content and not stderr_content:
            return ErrorCategory.UNKNOWN, "WinSCP failed to start - check WinSCP path and script"

        if "authentication failed" in all_content or "access denied" in all_content:
            return ErrorCategory.AUTH_FAILURE, "Authentication failed - check username/password"
        if "host key" in all_content and (
            "mismatch" in all_content or "changed" in all_content or "verification failed" in all_content
        ):
            return ErrorCategory.HOST_KEY_MISMATCH, "Host key mismatch - security issue"
        if "host key wasn't verified" in all_content:
            return ErrorCategory.HOST_KEY_MISMATCH, "Host key not verified - add hostkey fingerprint to config"
        if "server unexpectedly closed" in all_content or "connection has been unexpectedly closed" in all_content:
            return ErrorCategory.CONNECTION_REFUSED, "Server closed connection - may be rate limited"
        if "connection refused" in all_content or "could not connect" in all_content or "cannot connect" in all_content:
            return ErrorCategory.CONNECTION_REFUSED, "Connection refused - server may be down or blocking"
        if "permission denied" in all_content:
            return ErrorCategory.PERMISSION_DENIED, "Permission denied - check remote path permissions"
        if "no space" in all_content or "disk full" in all_content or "quota" in all_content:
            return ErrorCategory.DISK_FULL, "Remote disk full or quota exceeded"
        if "no such file" in all_content or "file not found" in all_content:
            return ErrorCategory.FILE_NOT_FOUND, "Local file not found"
        if "network" in all_content and "error" in all_content:
            return ErrorCategory.NETWORK_ERROR, "Network error - will retry"
        if "timeout" in all_content or "timed out" in all_content:
            return ErrorCategory.TIMEOUT, "Connection or transfer timeout - will retry"
        if log_content:
            return ErrorCategory.TRANSFER_ERROR, "Transfer error - check session log for details"
        if stderr_content.strip():
            return ErrorCategory.UNKNOWN, f"WinSCP error: {stderr_content.strip()[:100]}"
        return ErrorCategory.UNKNOWN, "Unknown error - no log output"

    def _should_retry_error(self, category: ErrorCategory) -> bool:
        return category not in {
            ErrorCategory.AUTH_FAILURE,
            ErrorCategory.HOST_KEY_MISMATCH,
            ErrorCategory.PERMISSION_DENIED,
            ErrorCategory.DISK_FULL,
        }

    def _check_session_completion(self, session: MicroSession) -> bool:
        complete_marker = self.scripts_dir / f"session_{session.session_number:03d}_complete.marker"
        failed_marker = self.scripts_dir / f"session_{session.session_number:03d}_failed.marker"

        if complete_marker.exists():
            session.state = SessionState.COMPLETED
            session.completed_at = datetime.now()
            session.exit_code = 0
            return True

        if failed_marker.exists():
            session.state = SessionState.FAILED
            session.completed_at = datetime.now()
            try:
                content = failed_marker.read_text(encoding="utf-8", errors="replace")
                if "exitcode=" in content:
                    session.exit_code = int(content.split("exitcode=")[1].split()[0])
            except Exception:
                session.exit_code = -1
            session.error_category, session.error_message = self._classify_error(session)
            return True
        return False

    def _finalize_session(self, session: MicroSession) -> None:
        duration = 0.0
        if session.started_at and session.completed_at:
            duration = (session.completed_at - session.started_at).total_seconds()

        if session.state == SessionState.COMPLETED:
            self.debug.session_event(
                session.session_number,
                "Session completed successfully",
                {
                    "files": len(session.files),
                    "duration_sec": f"{duration:.1f}",
                    "size": self._format_size(session.total_size_bytes),
                },
            )
            for tracked_file in session.files:
                self.tracking_manager.update_status(tracked_file.filepath, FileStatus.COMPLETE)
                self.tracking_manager.set_verified(tracked_file.filepath, tracked_file.filename)
                self.tracking_manager.mark_for_deletion(tracked_file.filepath)
                self.stats["total_uploaded"] += 1
                self.stats["total_bytes_uploaded"] += tracked_file.size_bytes
            self.stats["sessions_completed"] += 1

            for suffix in ("_complete.marker", "_failed.marker"):
                marker_path = self.scripts_dir / f"session_{session.session_number:03d}{suffix}"
                if marker_path.exists():
                    marker_path.unlink()
        elif session.state == SessionState.FAILED:
            is_fast_failure = duration < FAST_FAILURE_THRESHOLD
            self.debug.session_event(
                session.session_number,
                "FAST FAILURE" if is_fast_failure else "Session failed",
                {
                    "exit_code": session.exit_code,
                    "error_category": session.error_category.value,
                    "error_message": session.error_message,
                    "duration_sec": f"{duration:.1f}",
                },
            )
            should_retry = self._should_retry_error(session.error_category)
            retry_at = time.time() + RETRY_BACKOFF_SECONDS
            category_name = session.error_category.value
            self.stats["sessions_failed"] += 1
            self.stats["errors_by_category"][category_name] = (
                self.stats["errors_by_category"].get(category_name, 0) + 1
            )

            for tracked_file in session.files:
                if should_retry and tracked_file.retry_count < self.op_config.max_retries:
                    self.tracking_manager.update_status(
                        tracked_file.filepath, FileStatus.FAILED, session.error_message
                    )
                    self.failed_file_retry_times[tracked_file.filepath] = retry_at
                else:
                    self.tracking_manager.update_status(
                        tracked_file.filepath,
                        FileStatus.FAILED,
                        f"Permanent failure: {session.error_message}",
                    )
                    self.stats["total_failed"] += 1

        with self.session_lock:
            self.active_sessions.pop(session.session_number, None)

    def _scan_for_new_files(self) -> int:
        source_folder = Path(self.op_config.pst_source_folder)
        get_logger().log_scan_started(str(source_folder))
        if not source_folder.exists():
            self.debug.warn("SCAN", f"Source folder does not exist: {source_folder}")
            return 0

        new_count = 0
        for filepath in source_folder.glob(self.op_config.file_pattern):
            filepath_str = str(filepath)
            if self.tracking_manager.get_file(filepath_str):
                continue
            try:
                size_bytes = filepath.stat().st_size
                tracked_file = self.tracking_manager.add_file(filepath_str, size_bytes)
                if tracked_file is not None:
                    new_count += 1
                    self.debug.file_event(
                        filepath.name,
                        "Discovered new file",
                        {"size": self._format_size(size_bytes)},
                    )
            except OSError as exc:
                self.debug.warn("SCAN", f"Cannot access file: {filepath}", {"error": str(exc)})

        total_files = self.tracking_manager.get_summary()["total_files"]
        get_logger().log_scan_completed(new_count, total_files)
        if new_count > 0:
            self.debug.info("SCAN", f"Scan complete: {new_count} new files found")
        return new_count

    def _get_pending_files(self) -> List[TrackedFile]:
        pending = list(self.tracking_manager.get_files_by_status(FileStatus.PENDING))
        for tracked_file in self.tracking_manager.get_failed_files(self.op_config.max_retries):
            self.tracking_manager.reset_file_for_retry(tracked_file.filepath)
            updated = self.tracking_manager.get_file(tracked_file.filepath)
            if updated is not None:
                pending.append(updated)
        return pending

    def _get_pending_files_with_backoff(self) -> List[TrackedFile]:
        current_time = time.time()
        ready_files: List[TrackedFile] = []
        for tracked_file in self._get_pending_files():
            retry_time = self.failed_file_retry_times.get(tracked_file.filepath, 0)
            if current_time >= retry_time:
                ready_files.append(tracked_file)
        return ready_files

    def _can_spawn_session(self) -> Tuple[bool, str]:
        active_count = self._get_active_session_count()
        if active_count >= self.max_sessions:
            return False, f"At max sessions ({active_count}/{self.max_sessions})"

        current_time = time.time()
        if self.last_spawn_time > 0:
            elapsed = current_time - self.last_spawn_time
            if elapsed < SESSION_SPAWN_DELAY_SECONDS:
                return False, f"Rate limited, wait {SESSION_SPAWN_DELAY_SECONDS - elapsed:.0f}s"
        return True, "OK"

    def _allocate_files_to_sessions(self) -> None:
        can_spawn, reason = self._can_spawn_session()
        if not can_spawn:
            return

        pending = self._get_pending_files_with_backoff()
        if not pending:
            return

        available_slots = self.max_sessions - self._get_active_session_count()
        if available_slots <= 0:
            return

        self.debug.debug(
            "ALLOCATE",
            "Allocating files to sessions",
            {
                "pending_files": len(pending),
                "available_slots": available_slots,
                "total_size": self._format_size(sum(tracked_file.size_bytes for tracked_file in pending)),
                "spawn_mode": reason,
            },
        )
        queues = self._build_queue(pending)
        if not queues:
            return

        session = self._spawn_session(queues[0])
        if session is not None:
            self.last_spawn_time = time.time()
            self.debug.info(
                "ALLOCATE",
                "Spawned 1 new session",
                {
                    "session": session.session_number,
                    "next_spawn_in": f"{SESSION_SPAWN_DELAY_SECONDS}s",
                },
            )

    def _monitor_sessions(self) -> None:
        with self.session_lock:
            sessions_to_check = list(self.active_sessions.values())

        for session in sessions_to_check:
            if self._check_session_completion(session):
                self._finalize_session(session)

    def _print_status(self) -> None:
        summary = self.tracking_manager.get_summary()
        active = self._get_active_session_count()
        elapsed = 0.0
        if self.stats["start_time"]:
            elapsed = (datetime.now() - self.stats["start_time"]).total_seconds()

        throughput_mbps = 0.0
        if elapsed > 0:
            throughput_mbps = (self.stats["total_bytes_uploaded"] * 8) / (elapsed * 1_000_000)

        current_time = time.time()
        files_in_backoff = sum(
            1 for retry_time in self.failed_file_retry_times.values() if retry_time > current_time
        )

        can_spawn, reason = self._can_spawn_session()
        if can_spawn:
            spawn_indicator = "READY"
        elif "wait" in reason.lower():
            spawn_indicator = reason.split("wait ", 1)[-1]
        else:
            spawn_indicator = "MAX"

        hours = int(elapsed // 3600)
        minutes = int((elapsed % 3600) // 60)
        seconds = int(elapsed % 60)
        line = (
            f"\r[{hours:02d}:{minutes:02d}:{seconds:02d}] "
            f"Active: {active}/{self.max_sessions} | "
            f"Uploaded: {self.stats['total_uploaded']} "
            f"({self._format_size(self.stats['total_bytes_uploaded'])}) | "
            f"Failed: {self.stats['total_failed']} | "
            f"Pending: {summary['pending']}"
        )
        if files_in_backoff > 0:
            line += f" ({files_in_backoff} in backoff)"
        line += f" | Spawn: {spawn_indicator} | Speed: {throughput_mbps:.1f} Mbps    "
        print(line, end="", flush=True)

    def run(self) -> None:
        self.running = True
        self.stats["start_time"] = datetime.now()
        print("\n" + "=" * 70)
        print("MultiSFTP Daemon Mode - Continuous Upload Orchestrator")
        print("=" * 70)
        print(f"  Source folder:    {self.op_config.pst_source_folder}")
        print(f"  Remote path:      {self.sftp_config.remote_path}@{self.sftp_config.host}")
        print(f"  Max sessions:     {self.max_sessions}")
        print(f"  Scan interval:    {self.scan_interval} seconds")
        print(
            f"  Queue target:     {self._format_size(QUEUE_TARGET_MIN)} - "
            f"{self._format_size(QUEUE_TARGET_MAX)}"
        )
        print(f"  Debug log:        {self.working_dir / 'daemon_debug.log'}")
        print("-" * 70)
        print("  Rate Limiting Settings:")
        print(f"    - Spawn delay:     {SESSION_SPAWN_DELAY_SECONDS}s between each new session")
        print(f"    - Retry backoff:   {RETRY_BACKOFF_SECONDS}s before retrying failed files")
        print("=" * 70)
        print("\nPress Ctrl+C to gracefully stop...\n")

        self.debug.info("RUN", "Daemon main loop starting")
        initial_new = self._scan_for_new_files()
        self.debug.info("RUN", f"Initial scan found {initial_new} files")

        last_scan = time.time()
        last_status = time.time()
        try:
            while self.running and not self.shutdown_requested:
                current_time = time.time()
                if current_time - last_scan >= self.scan_interval:
                    self._scan_for_new_files()
                    last_scan = current_time
                self._monitor_sessions()
                if not self.shutdown_requested:
                    self._allocate_files_to_sessions()
                if current_time - last_status >= 1:
                    self._print_status()
                    last_status = current_time
                if shutdown_requested:
                    self.shutdown_requested = True
                time.sleep(0.5)
        except KeyboardInterrupt:
            self.shutdown_requested = True
            self.debug.info("SHUTDOWN", "Shutdown requested by user (Ctrl+C)")
            print("\n\n[!] Shutdown requested - waiting for active sessions to complete...")

        self._graceful_shutdown()

    def _graceful_shutdown(self) -> None:
        self.debug.info("SHUTDOWN", "Beginning graceful shutdown")
        while self._get_active_session_count() > 0:
            self._monitor_sessions()
            active = self._get_active_session_count()
            print(
                f"\r[*] Waiting for {active} active session(s) to complete...    ",
                end="",
                flush=True,
            )
            time.sleep(1)
        print()

        elapsed = 0.0
        if self.stats["start_time"]:
            elapsed = (datetime.now() - self.stats["start_time"]).total_seconds()

        print("\n" + "=" * 60)
        print("Session Summary")
        print("=" * 60)
        print(f"  Runtime:              {elapsed / 60:.1f} minutes")
        print(f"  Files uploaded:       {self.stats['total_uploaded']}")
        print(f"  Data uploaded:        {self._format_size(self.stats['total_bytes_uploaded'])}")
        print(f"  Files failed:         {self.stats['total_failed']}")
        print(f"  Sessions completed:   {self.stats['sessions_completed']}")
        print(f"  Sessions failed:      {self.stats['sessions_failed']}")
        if self.stats["errors_by_category"]:
            print("\n  Errors by category:")
            for category, count in self.stats["errors_by_category"].items():
                print(f"    {category}: {count}")

        summary = self.tracking_manager.get_summary()
        print(f"\n  Files for deletion:   {summary['marked_for_deletion']}")
        print(f"  Debug log:            {self.working_dir / 'daemon_debug.log'}")
        print("=" * 60)

        get_logger().log_shutdown("Daemon complete")
        self.debug.info(
            "SHUTDOWN",
            "Daemon stopped",
            {
                "runtime_minutes": f"{elapsed / 60:.1f}",
                "uploaded": self.stats["total_uploaded"],
                "failed": self.stats["total_failed"],
            },
        )


class MultiSFTPApp:
    def __init__(self, config_path: str = DEFAULT_CONFIG_PATH):
        self.config_path = config_path
        self.config: Optional[AppConfig] = None
        self.config_source = "built-in defaults"
        self.tracking_manager: Optional[TrackingManager] = None

    def load_config(self) -> AppConfig:
        self.config = AppConfig.load(self.config_path)
        self.config_source = self.config_path if os.path.exists(self.config_path) else "built-in defaults"
        return self.config

    def _prepare_working_directory(self) -> Tuple[bool, str]:
        working_dir = Path(self.config.operational.working_directory)
        try:
            working_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            return False, f"Cannot access working directory '{working_dir}': {exc}"
        return True, ""

    def initialize_tracking(self) -> TrackingManager:
        if self.config is None:
            self.load_config()
        initialize_logger(self.config.operational.working_directory)
        get_logger().log_startup(VERSION)
        get_logger().log_config_loaded(self.config_source, self.config.operational.session_count)
        self.tracking_manager = TrackingManager(self.config.operational.working_directory)
        return self.tracking_manager

    def cmd_init(self, args) -> int:
        if os.path.exists(self.config_path) and not args.force:
            print(f"[!] Configuration file already exists: {self.config_path}")
            print("[*] Use --force to overwrite it.")
            return 1

        create_default_config(self.config_path)
        print(f"[+] Created starter configuration at: {self.config_path}")
        print("[*] Update username, password, source folder, and working directory before running uploads.")
        return 0

    def cmd_status(self, args) -> int:
        self.load_config()
        valid, message = self.config.validate_for_status()
        if not valid:
            print(f"[!] Configuration error: {message}")
            return 1
        valid, message = self._prepare_working_directory()
        if not valid:
            print(f"[!] Configuration error: {message}")
            return 1

        tracking_manager = self.initialize_tracking()
        summary = tracking_manager.get_summary()
        tracking_path = Path(self.config.operational.working_directory) / "upload_tracking.csv"

        print("\n" + "=" * 60)
        print("MultiSFTP Status Report")
        print("=" * 60)
        print(f"  Config source:        {self.config_source}")
        print(f"  Tracking file:        {tracking_path}")
        print(f"\n  Total Files:          {summary['total_files']:>9}")
        print(f"  Total Size:           {format_size(summary['total_size_bytes']):>9}")
        print("\n  File Status:")
        print(f"    Pending:            {summary['pending']:>9}")
        print(f"    Queued:             {summary['queued']:>9}")
        print(f"    Uploading:          {summary['uploading']:>9}")
        print(f"    Complete:           {summary['complete']:>9}")
        print(f"    Verified:           {summary['verified']:>9}")
        print(f"    Failed:             {summary['failed']:>9}")
        print(f"    Skipped:            {summary['skip']:>9}")
        print("\n  Deletion Status:")
        print(f"    Marked for deletion:{summary['marked_for_deletion']:>9}")

        total_files = summary["total_files"]
        if total_files > 0:
            done = summary["complete"] + summary["verified"]
            progress_pct = done / total_files * 100
            bar_width = 40
            filled = int(bar_width * progress_pct / 100)
            bar = "=" * filled + "-" * (bar_width - filled)
            print(f"\n  Progress: [{bar}] {progress_pct:.1f}%")

        total_size = summary["total_size_bytes"]
        if total_size > 0:
            uploaded = summary["uploaded_size_bytes"]
            uploaded_pct = uploaded / total_size * 100
            print(
                f"  Uploaded: {format_size(uploaded)} / {format_size(total_size)} "
                f"({uploaded_pct:.1f}%)"
            )

        if args.show_failed and summary["failed"] > 0:
            print("\n  Failed Files:")
            failed_files = tracking_manager.get_files_by_status(FileStatus.FAILED)
            for tracked_file in failed_files[:10]:
                print(f"    - {tracked_file.filename}")
                if tracked_file.last_error:
                    print(f"      Error: {tracked_file.last_error[:90]}")
            if len(failed_files) > 10:
                print(f"    ... and {len(failed_files) - 10} more")

        if args.show_deletable:
            deletable = tracking_manager.get_files_marked_for_deletion()
            if deletable:
                print(f"\n  Files Safe for Deletion ({len(deletable)}):")
                for tracked_file in deletable[:10]:
                    print(f"    - {tracked_file.filename}")
                if len(deletable) > 10:
                    print(f"    ... and {len(deletable) - 10} more")

        return 0

    def cmd_test_connection(self, args) -> int:
        self.load_config()
        if args.hostkey:
            self.config.sftp.hostkey_fingerprint = args.hostkey
        valid, message = self.config.validate_for_connection_test()
        if not valid:
            print(f"[!] Configuration error: {message}")
            return 1
        valid, message = self._prepare_working_directory()
        if not valid:
            print(f"[!] Configuration error: {message}")
            return 1

        working_dir = Path(self.config.operational.working_directory)
        scripts_dir = working_dir / "scripts"
        logs_dir = working_dir / "session_logs"
        scripts_dir.mkdir(parents=True, exist_ok=True)
        logs_dir.mkdir(parents=True, exist_ok=True)

        initialize_logger(str(working_dir))
        get_logger().log_startup(VERSION)
        get_logger().log_config_loaded(self.config_source, self.config.operational.session_count)

        script_path = scripts_dir / "connection_test.txt"
        log_path = logs_dir / "connection_test.log"
        stdout_path = logs_dir / "connection_test_stdout.txt"
        stderr_path = logs_dir / "connection_test_stderr.txt"

        connection_url = f"sftp://{escape_url(self.config.sftp.username)}"
        if self.config.sftp.password and not self.config.sftp.private_key_path:
            connection_url += f":{escape_url(self.config.sftp.password)}"
        connection_url += f"@{self.config.sftp.host}"
        if self.config.sftp.port != 22:
            connection_url += f":{self.config.sftp.port}"
        connection_url += "/"

        option_parts = []
        if self.config.sftp.hostkey_fingerprint:
            option_parts.append(f'-hostkey="{self.config.sftp.hostkey_fingerprint}"')
        if self.config.sftp.private_key_path:
            option_parts.append(f'-privatekey="{self.config.sftp.private_key_path}"')
        option_parts.append(f"-timeout={self.config.sftp.connection_timeout_seconds}")
        option_parts.append(
            "-rawsettings "
            f"PingInterval={self.config.sftp.keepalive_interval_seconds} "
            f"PingType={self.config.sftp.ping_type} "
            f"SendBuf={self.config.sftp.send_buffer}"
        )

        script_lines = [
            "# WinSCP Connection Test Script",
            f"# Generated: {datetime.now().isoformat()}",
            "",
            "option batch abort",
            "option confirm off",
            "",
            f"open {connection_url} {' '.join(option_parts)}",
            f'cd "{self.config.sftp.remote_path}"',
            "pwd",
            "ls",
            "close",
            "exit",
        ]
        with open(script_path, "w", encoding="utf-8") as handle:
            handle.write("\n".join(script_lines))

        command = [
            self.config.operational.winscp_path,
            f"/log={log_path}",
            "/loglevel=2",
            f"/script={script_path}",
        ]

        print("[*] Running WinSCP connection test...")
        print(f"    Config source: {self.config_source}")
        print(f"    Host: {self.config.sftp.host}")
        print(f"    Remote path: {self.config.sftp.remote_path}")
        print(f"    Log file: {log_path}")

        try:
            result = subprocess.run(
                command,
                cwd=str(working_dir),
                capture_output=True,
                text=True,
                timeout=max(self.config.sftp.connection_timeout_seconds + 60, 120),
            )
        except subprocess.TimeoutExpired:
            print("[!] Connection test timed out.")
            return 1
        except Exception as exc:
            print(f"[!] Failed to start WinSCP: {exc}")
            return 1

        stdout_text = result.stdout or ""
        stderr_text = result.stderr or ""
        stdout_path.write_text(stdout_text, encoding="utf-8")
        stderr_path.write_text(stderr_text, encoding="utf-8")

        if result.returncode == 0:
            print("[+] Connection test passed.")
            if stdout_text.strip():
                print("\n[*] WinSCP output:")
                print(stdout_text.strip()[:800])
            return 0

        print(f"[!] Connection test failed with exit code {result.returncode}.")
        if stderr_text.strip():
            print("\n[*] stderr:")
            print(stderr_text.strip()[:800])

        if log_path.exists():
            try:
                tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-20:]
                if tail:
                    print("\n[*] Last 20 lines of connection_test.log:")
                    print("\n".join(tail))
            except Exception:
                pass

        return 1

    def cmd_daemon(self, args) -> int:
        self.load_config()

        if args.sessions:
            self.config.operational.session_count = args.sessions
        if args.scan_interval:
            self.config.operational.scan_interval_seconds = args.scan_interval
        if args.hostkey:
            self.config.sftp.hostkey_fingerprint = args.hostkey

        valid, message = self.config.validate_for_daemon()
        if not valid:
            print(f"[!] Configuration error: {message}")
            if self.config_source == "built-in defaults":
                print("[*] Create or edit config.json with real credentials and local paths.")
            return 1
        valid, message = self._prepare_working_directory()
        if not valid:
            print(f"[!] Configuration error: {message}")
            return 1

        initialize_logger(self.config.operational.working_directory)
        get_logger().log_startup(VERSION)
        get_logger().log_config_loaded(self.config_source, self.config.operational.session_count)

        daemon = DaemonOrchestrator(self.config)
        daemon.run()
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="MultiSFTP - Single-file daemon-centric SFTP upload orchestrator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python multiSFTP.py init
  python multiSFTP.py daemon
  python multiSFTP.py daemon --sessions 25
  python multiSFTP.py status --show-failed
  python multiSFTP.py test-connection

Configuration behavior:
  - Built-in defaults are always present.
  - If config.json exists, it overrides those defaults.
  - Command-line flags override both for the current run.
""",
    )
    parser.add_argument(
        "--config",
        "-c",
        default=DEFAULT_CONFIG_PATH,
        help="Path to configuration file (default: config.json)",
    )
    parser.add_argument("--version", action="version", version=f"MultiSFTP {VERSION}")

    subparsers = parser.add_subparsers(dest="command", help="Commands")
    init_parser = subparsers.add_parser("init", help="Create a starter config.json")
    init_parser.add_argument("--force", "-f", action="store_true", help="Overwrite an existing config file")

    daemon_parser = subparsers.add_parser("daemon", help="Run continuous daemon mode")
    daemon_parser.add_argument("--sessions", "-s", type=int, help="Override max parallel sessions")
    daemon_parser.add_argument("--scan-interval", type=int, help="Override seconds between source folder scans")
    daemon_parser.add_argument(
        "--hostkey",
        help="Override SSH host key fingerprint for this run",
    )

    status_parser = subparsers.add_parser("status", help="Show tracking and upload status")
    status_parser.add_argument("--show-failed", "-f", action="store_true", help="Show failed file details")
    status_parser.add_argument(
        "--show-deletable",
        "-d",
        action="store_true",
        help="Show files marked safe for deletion",
    )

    test_parser = subparsers.add_parser("test-connection", help="Run a WinSCP connectivity check")
    test_parser.add_argument(
        "--hostkey",
        help="Override SSH host key fingerprint for this run",
    )
    return parser


def main() -> int:
    signal.signal(signal.SIGINT, signal_handler)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, signal_handler)

    parser = build_parser()
    args = parser.parse_args()
    if not args.command:
        parser.print_help()
        return 1

    app = MultiSFTPApp(config_path=args.config)
    commands = {
        "init": app.cmd_init,
        "daemon": app.cmd_daemon,
        "status": app.cmd_status,
        "test-connection": app.cmd_test_connection,
    }
    return commands[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
