from __future__ import annotations

import io
import os
import threading
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Callable, Dict, Optional

from lumibot.constants import LUMIBOT_CACHE_FOLDER
from lumibot.credentials import CACHE_REMOTE_CONFIG
from lumibot.tools.lumibot_logger import get_logger

logger = get_logger(__name__)


class CacheMode(str, Enum):
    DISABLED = "disabled"
    S3_READWRITE = "s3_readwrite"
    S3_READONLY = "s3_readonly"


@dataclass(frozen=True)
class BacktestCacheSettings:
    backend: str
    mode: CacheMode
    bucket: Optional[str] = None
    prefix: str = ""
    region: Optional[str] = None
    access_key_id: Optional[str] = None
    secret_access_key: Optional[str] = None
    session_token: Optional[str] = None
    version: str = "v1"
    # Optional read-only fallback location (same S3 account and credentials). A read that misses
    # the primary location is retried here. Nothing is ever written to it.
    fallback_bucket: Optional[str] = None
    fallback_prefix: str = ""
    fallback_version: Optional[str] = None  # None means "same version as the primary location"
    # fallback_mode "prefer_larger": when both locations hold the same key, read the fallback copy
    # if it is larger (a fuller copy of the same series). The fallback is still never written.
    fallback_prefer_larger: bool = False

    @staticmethod
    def from_env(env: Dict[str, Optional[str]]) -> Optional["BacktestCacheSettings"]:
        backend = (env.get("backend") or "local").strip().lower()
        mode_raw = (env.get("mode") or "disabled").strip().lower()

        if backend != "s3":
            return None

        if mode_raw in ("disabled", "off", "local"):
            return None

        if mode_raw in ("readwrite", "rw", "s3_readwrite"):
            mode = CacheMode.S3_READWRITE
        elif mode_raw in ("readonly", "ro", "s3_readonly"):
            mode = CacheMode.S3_READONLY
        else:
            raise ValueError(
                f"Unsupported LUMIBOT_CACHE_MODE '{mode_raw}'. "
                "Expected one of: disabled, readwrite, readonly."
            )

        bucket = (env.get("s3_bucket") or "").strip()
        if not bucket:
            raise ValueError("LUMIBOT_CACHE_S3_BUCKET must be set when using the S3 cache backend.")

        prefix = (env.get("s3_prefix") or "").strip().strip("/")
        region = (env.get("s3_region") or "").strip() or None
        access_key_id = (env.get("s3_access_key_id") or "").strip() or None
        secret_access_key = (env.get("s3_secret_access_key") or "").strip() or None
        session_token = (env.get("s3_session_token") or "").strip() or None
        version = (env.get("s3_version") or "v1").strip().strip("/")

        if not version:
            version = "v1"

        fallback_bucket = None
        fallback_prefix = ""
        fallback_version = None
        fallback_mode = (env.get("fallback_mode") or "readonly").strip().lower()
        candidate = (env.get("fallback_s3_bucket") or "").strip()
        if candidate and fallback_mode not in ("off", "disabled", "false", "0"):
            fb_prefix = (env.get("fallback_s3_prefix") or "").strip().strip("/")
            fb_version = (env.get("fallback_s3_version") or "").strip().strip("/") or None
            if not (candidate == bucket and fb_prefix == prefix and fb_version in (None, version)):
                fallback_bucket = candidate
                fallback_prefix = fb_prefix
                fallback_version = fb_version

        return BacktestCacheSettings(
            backend=backend,
            mode=mode,
            bucket=bucket,
            prefix=prefix,
            region=region,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            session_token=session_token,
            version=version,
            fallback_bucket=fallback_bucket,
            fallback_prefix=fallback_prefix,
            fallback_version=fallback_version,
            fallback_prefer_larger=bool(fallback_bucket) and fallback_mode in ("prefer_larger", "prefer-larger"),
        )


class _StubbedS3ErrorCodes:
    NOT_FOUND = {"404", "400", "NoSuchKey", "NotFound"}


def _telemetry_cache(event: str, payload: dict | None, *, nbytes: float = 0, seconds: float = 0.0) -> None:
    """Mirror a cache event into the run telemetry, attributed to the payload's provider."""
    try:
        from lumibot.tools import backtest_telemetry

        provider = payload.get("provider") if isinstance(payload, dict) else None
        asset_class = None
        if isinstance(payload, dict):
            asset_class = payload.get("asset_type") or payload.get("asset_class")
        backtest_telemetry.record_cache(event, layer="backtest_cache", source=str(provider) if provider else None,
                                        asset_class=str(asset_class) if asset_class else None,
                                        nbytes=int(nbytes or 0), seconds=float(seconds or 0.0))
    except Exception:
        pass


class _PreferFallback(Exception):
    """Internal signal: read this key from the fallback first."""


class _FallbackReadClient:
    """Wraps the primary S3 client so reads that miss fall back to a second, read-only location.

    Only ``get_object`` and ``download_file`` can reach the fallback location. Every other call
    (uploads, conditional puts) passes straight to the primary client and its own bucket, so the
    fallback is never written, overwritten or deleted through this path.
    """

    def __init__(self, primary, settings: BacktestCacheSettings, manager: "BacktestCacheManager") -> None:
        self._primary = primary
        self._settings = settings
        self._manager = manager
        self._unusable = False
        self._missing: set[str] = set()
        self._larger: dict[str, bool] = {}
        self._lock = threading.Lock()

    def __getattr__(self, name):
        return getattr(self._primary, name)

    def _fallback_key(self, bucket: str, key: str) -> Optional[str]:
        settings = self._settings
        if self._unusable or bucket != settings.bucket:
            return None
        primary_root = "/".join(c.strip("/") for c in (settings.prefix, settings.version) if c) + "/"
        if not key.startswith(primary_root):
            return None
        fallback_root = "/".join(
            c.strip("/") for c in (settings.fallback_prefix, settings.fallback_version or settings.version) if c
        ) + "/"
        return fallback_root + key[len(primary_root):]

    def _try_fallback(self, key: str, read):
        """Run ``read(bucket, fallback_key)``; None when the fallback cannot serve the key."""
        with self._lock:
            if key in self._missing:
                return None
        started = time.perf_counter()
        try:
            result = read(self._settings.fallback_bucket, key)
        except Exception as exc:
            if BacktestCacheManager._is_not_found_error(exc):
                with self._lock:
                    self._missing.add(key)
            else:
                # Cannot read the fallback at all (for example no permission): stop trying and
                # behave as if there were no fallback, so the run still falls through to the provider.
                with self._lock:
                    already = self._unusable
                    self._unusable = True
                if not already:
                    logger.warning(
                        "[REMOTE_CACHE][FALLBACK_DISABLED] fallback cache not readable (%s); "
                        "continuing without it", BacktestCacheManager._describe_error(exc),
                    )
            return None
        return result, time.perf_counter() - started

    def _fallback_head_executor(self):
        executor = getattr(self, "_head_executor", None)
        if executor is None:
            with self._lock:
                executor = getattr(self, "_head_executor", None)
                if executor is None:
                    from concurrent.futures import ThreadPoolExecutor

                    executor = ThreadPoolExecutor(max_workers=16, thread_name_prefix="s3-fallback-head")
                    self._head_executor = executor
        return executor

    def _head_size(self, bucket: str, key: str) -> int:
        try:
            return int(self._primary.head_object(Bucket=bucket, Key=key).get("ContentLength") or 0)
        except Exception:
            return 0

    def _fallback_is_larger(self, bucket, key) -> bool:
        """True when the fallback holds the same key with more bytes than the primary copy.

        Size is the test because both copies are the same series under the same name, so the
        fuller one is the larger file. Any doubt (no size, no permission, missing copy) keeps the
        normal order: primary first, fallback only on a miss.
        """
        if not self._settings.fallback_prefer_larger or not isinstance(key, str):
            return False
        with self._lock:
            if self._unusable:
                return False
            known = self._larger.get(key)
        if known is not None:
            return known
        fallback_key = self._fallback_key(bucket, key)
        larger = False
        if fallback_key is not None:
            try:
                pool = self._fallback_head_executor()
                fb_future = pool.submit(self._head_size, self._settings.fallback_bucket, fallback_key)
                primary_size = self._head_size(bucket, key)
                fallback_size = fb_future.result()
                larger = fallback_size > primary_size > 0
            except Exception:
                larger = False
        with self._lock:
            self._larger[key] = larger
        return larger

    def get_object(self, *args, **kwargs):
        bucket = kwargs.get("Bucket")
        key = kwargs.get("Key")
        # Fast path: when fallback_prefer_larger is enabled and the key has not been checked yet,
        # overlap the primary get_object with the fallback head_object so the common case
        # (primary >= fallback) completes in 1 RTT instead of 3 sequential S3 round-trips.
        if (
            self._settings.fallback_prefer_larger
            and isinstance(key, str)
            and isinstance(bucket, str)
        ):
            with self._lock:
                unusable = self._unusable
                known = self._larger.get(key)
            if not unusable and known is None:
                fallback_key = self._fallback_key(bucket, key)
                if fallback_key is not None:
                    pool = self._fallback_head_executor()
                    fb_size_future = pool.submit(
                        self._head_size, self._settings.fallback_bucket, fallback_key
                    )
                    try:
                        primary_resp = self._primary.get_object(*args, **kwargs)
                    except Exception as exc:
                        fb_size_future.cancel()
                        if not BacktestCacheManager._is_not_found_error(exc):
                            raise
                        served = self._try_fallback(
                            fallback_key,
                            lambda fb_bucket, fb_key: self._primary.get_object(
                                **{**kwargs, "Bucket": fb_bucket, "Key": fb_key}
                            ),
                        )
                        if served is None:
                            raise exc
                        response, elapsed = served
                        nbytes = int(response.get("ContentLength") or 0) if isinstance(response, dict) else 0
                        self._manager._record_fallback_hit(key, nbytes, elapsed)
                        return {k: v for k, v in dict(response).items() if k not in ("ETag", "VersionId")}
                    primary_size = int(primary_resp.get("ContentLength") or 0) if isinstance(primary_resp, dict) else 0
                    fallback_size = fb_size_future.result()
                    larger = fallback_size > primary_size > 0
                    with self._lock:
                        self._larger[key] = larger
                    if not larger:
                        return primary_resp
                    # Fallback is larger: close primary stream cleanly and serve fallback copy.
                    body = primary_resp.get("Body") if isinstance(primary_resp, dict) else None
                    if body is not None and hasattr(body, "close"):
                        try:
                            body.close()
                        except Exception:
                            pass
                    served = self._try_fallback(
                        fallback_key,
                        lambda fb_bucket, fb_key: self._primary.get_object(
                            **{**kwargs, "Bucket": fb_bucket, "Key": fb_key}
                        ),
                    )
                    if served is None:
                        return self._primary.get_object(*args, **kwargs)
                    response, elapsed = served
                    nbytes = int(response.get("ContentLength") or 0) if isinstance(response, dict) else 0
                    self._manager._record_fallback_hit(key, nbytes, elapsed)
                    return {k: v for k, v in dict(response).items() if k not in ("ETag", "VersionId")}
        try:
            if self._fallback_is_larger(bucket, key):
                raise _PreferFallback()
            return self._primary.get_object(*args, **kwargs)
        except Exception as exc:
            preferred = isinstance(exc, _PreferFallback)
            if preferred:
                served = self._try_fallback(
                    self._fallback_key(bucket, key),
                    lambda fb_bucket, fb_key: self._primary.get_object(**{**kwargs, "Bucket": fb_bucket, "Key": fb_key}),
                )
                if served is None:
                    return self._primary.get_object(*args, **kwargs)
                response, elapsed = served
                nbytes = int(response.get("ContentLength") or 0) if isinstance(response, dict) else 0
                self._manager._record_fallback_hit(key, nbytes, elapsed)
                return {k: v for k, v in dict(response).items() if k not in ("ETag", "VersionId")}
            if not BacktestCacheManager._is_not_found_error(exc) or not isinstance(key, str):
                raise
            fallback_key = self._fallback_key(bucket, key)
            if fallback_key is None:
                raise
            served = self._try_fallback(
                fallback_key,
                lambda fb_bucket, fb_key: self._primary.get_object(**{**kwargs, "Bucket": fb_bucket, "Key": fb_key}),
            )
            if served is None:
                raise exc
            response, elapsed = served
            nbytes = int(response.get("ContentLength") or 0) if isinstance(response, dict) else 0
            self._manager._record_fallback_hit(key, nbytes, elapsed)
            # The fallback's version tag must never become a condition on a write to the primary.
            return {k: v for k, v in dict(response).items() if k not in ("ETag", "VersionId")}

    def download_file(self, bucket, key, filename, *args, **kwargs):
        try:
            if self._fallback_is_larger(bucket, key):
                raise _PreferFallback()
            return self._primary.download_file(bucket, key, filename, *args, **kwargs)
        except Exception as exc:
            if isinstance(exc, _PreferFallback):
                def read_preferred(fb_bucket, fb_key):
                    self._primary.download_file(fb_bucket, fb_key, filename, *args, **kwargs)
                    return None

                served = self._try_fallback(self._fallback_key(bucket, key), read_preferred)
                if served is None:
                    return self._primary.download_file(bucket, key, filename, *args, **kwargs)
                try:
                    nbytes = Path(filename).stat().st_size
                except Exception:
                    nbytes = 0
                self._manager._record_fallback_hit(key, nbytes, served[1])
                return None
            if not BacktestCacheManager._is_not_found_error(exc) or not isinstance(key, str):
                raise
            fallback_key = self._fallback_key(bucket, key)
            if fallback_key is None:
                raise

            def read(fb_bucket, fb_key):
                self._primary.download_file(fb_bucket, fb_key, filename, *args, **kwargs)
                return None

            served = self._try_fallback(fallback_key, read)
            if served is None:
                raise exc
            _, elapsed = served
            try:
                nbytes = Path(filename).stat().st_size
            except Exception:
                nbytes = 0
            self._manager._record_fallback_hit(key, nbytes, elapsed)
            return None


class BacktestCacheManager:
    def __init__(
        self,
        settings: Optional[BacktestCacheSettings],
        client_factory: Optional[Callable[[BacktestCacheSettings], object]] = None,
    ) -> None:
        self._settings = settings
        self._client_factory = client_factory
        self._client = None
        self._client_lock = threading.Lock()
        # When using the S3 backend we want "fresh per run" semantics (never trust an on-disk file that
        # may have been produced by a previous cache version), but re-downloading the same object
        # repeatedly within a single backtest is prohibitively slow. Track which remote keys have been
        # downloaded in this process so we can safely reuse the local copy for the remainder of the run.
        self._downloaded_remote_keys: set[str] = set()
        self._downloaded_remote_keys_lock = threading.Lock()
        # Negative cache for remote keys that are missing in S3. Some backtest code paths can
        # repeatedly request the same cache file (especially when coverage metadata thrashes).
        # Without a miss-cache we end up doing thousands of failing S3 calls, which can dominate
        # cold-local/warm-S3 production runs.
        self._missing_remote_keys: set[str] = set()
        self._missing_remote_keys_lock = threading.Lock()
        self._remote_etags: Dict[str, str] = {}
        self._remote_etags_lock = threading.Lock()

        # Lightweight per-process accounting so we can quantify S3 hydration cost in production.
        # NOTE: This deliberately avoids logging per-object at INFO (too spammy); we log a single
        # summary line at the end of the backtest instead.
        self._stats_lock = threading.Lock()
        self._stats: Dict[str, float] = {
            "downloads": 0.0,
            "download_bytes": 0.0,
            "download_s": 0.0,
            "misses": 0.0,
            "local_reuse": 0.0,
            "inprocess_reuse": 0.0,
            "uploads": 0.0,
            "upload_bytes": 0.0,
            "upload_s": 0.0,
            "fallback_hits": 0.0,
            "fallback_bytes": 0.0,
        }

    def _record_fallback_hit(self, key: str, nbytes: int, seconds: float) -> None:
        with self._stats_lock:
            self._stats["fallback_hits"] += 1.0
            self._stats["fallback_bytes"] += float(nbytes or 0)
        try:
            from lumibot.tools import backtest_telemetry

            backtest_telemetry.record_cache(
                "hit", layer="fallback_cache", source=None, asset_class=None,
                nbytes=int(nbytes or 0), seconds=float(seconds or 0.0),
            )
        except Exception:
            pass

    @property
    def enabled(self) -> bool:
        return bool(self._settings and self._settings.mode != CacheMode.DISABLED)

    @property
    def mode(self) -> CacheMode:
        if not self.enabled:
            return CacheMode.DISABLED
        return self._settings.mode  # type: ignore[return-value]

    def ensure_local_file(
        self,
        local_path: Path,
        payload: Optional[Dict[str, object]] = None,
        force_download: bool = False,
        remote_relative: Optional[str] = None,
    ) -> bool:
        if not self.enabled:
            return False

        if not isinstance(local_path, Path):
            local_path = Path(local_path)

        remote_key = self.remote_key_for(local_path, payload, remote_relative=remote_relative)
        if remote_key is None:
            return False

        if self._settings and self._settings.backend == "s3":
            marker_path = local_path.with_suffix(local_path.suffix + ".s3key")

            # If the file was already downloaded (or produced) for this exact remote key, allow reuse
            # across backtest runs. This preserves cache-version isolation because `remote_key`
            # already includes `self._settings.version`.
            if local_path.exists() and not force_download and marker_path.exists():
                try:
                    marker_value = marker_path.read_text(encoding="utf-8").strip()
                except Exception:
                    marker_value = ""

                if marker_value == remote_key:
                    with self._stats_lock:
                        self._stats["local_reuse"] += 1.0
                    _telemetry_cache("hit", payload)
                    with self._downloaded_remote_keys_lock:
                        self._downloaded_remote_keys.add(remote_key)
                    return False

            # If we've already observed this remote key missing in S3 during the current process,
            # don't keep re-hitting S3 (miss storms can dominate option-heavy runs).
            if not local_path.exists() and not force_download:
                with self._missing_remote_keys_lock:
                    if remote_key in self._missing_remote_keys:
                        return False

            with self._downloaded_remote_keys_lock:
                already_downloaded = remote_key in self._downloaded_remote_keys

            # S3 cache mode: ensure we download the object at least once per process (fresh run
            # semantics), but then allow local reuse to avoid repeated downloads during the same
            # backtest.
            if local_path.exists() and already_downloaded and not force_download:
                with self._stats_lock:
                    self._stats["inprocess_reuse"] += 1.0
                _telemetry_cache("hit", payload)
                return False

            if local_path.exists():
                try:
                    local_path.unlink()
                except Exception:
                    pass
            if marker_path.exists():
                try:
                    marker_path.unlink()
                except Exception:
                    pass
            force_download = True
        elif local_path.exists() and not force_download:
            return False

        client = self._get_client()
        tmp_path = local_path.with_suffix(local_path.suffix + ".s3tmp")
        local_path.parent.mkdir(parents=True, exist_ok=True)

        try:
            started = time.perf_counter()
            if hasattr(client, "get_object"):
                # PERF: `boto3`'s `download_file` uses the high-level S3Transfer manager which can add
                # substantial overhead when hydrating thousands of *small* cache objects (common in
                # option-heavy backtests, where each contract has its own parquet file).
                #
                # Streaming `get_object` directly to disk avoids that overhead and is materially faster
                # for small objects. We still write via a temp file + atomic rename to keep the cache
                # consistent if a download is interrupted.
                response = client.get_object(Bucket=self._settings.bucket, Key=remote_key)
                etag = response.get("ETag")
                if isinstance(etag, str) and etag:
                    with self._remote_etags_lock:
                        self._remote_etags[remote_key] = etag
                body = response.get("Body")
                if body is None:
                    raise RuntimeError(f"S3 get_object missing Body for key={remote_key!r}")
                with tmp_path.open("wb") as handle:
                    while True:
                        chunk = body.read(1024 * 1024)
                        if not chunk:
                            break
                        handle.write(chunk)
                try:
                    body.close()
                except Exception:
                    pass
            else:
                # Test doubles may only implement the legacy `download_file` API.
                client.download_file(self._settings.bucket, remote_key, str(tmp_path))
            elapsed = time.perf_counter() - started
            downloaded_bytes = 0
            try:
                downloaded_bytes = tmp_path.stat().st_size
            except Exception:
                downloaded_bytes = 0
            os.replace(tmp_path, local_path)
            # Persist a tiny marker so future runs can reuse the file without an extra S3 roundtrip,
            # as long as the remote key (including cache version) matches.
            try:
                marker_path = local_path.with_suffix(local_path.suffix + ".s3key")
                marker_tmp = marker_path.with_suffix(marker_path.suffix + ".tmp")
                marker_path.parent.mkdir(parents=True, exist_ok=True)
                marker_tmp.write_text(remote_key, encoding="utf-8")
                os.replace(marker_tmp, marker_path)
            except Exception:
                pass
            logger.debug(
                "[REMOTE_CACHE][DOWNLOAD] %s -> %s", remote_key, local_path.as_posix()
            )
            with self._downloaded_remote_keys_lock:
                self._downloaded_remote_keys.add(remote_key)
            with self._stats_lock:
                self._stats["downloads"] += 1.0
                self._stats["download_s"] += float(elapsed)
                self._stats["download_bytes"] += float(downloaded_bytes)
            _telemetry_cache("hit", payload, nbytes=downloaded_bytes, seconds=elapsed)
            return True
        except Exception as exc:  # pragma: no cover - narrow in helper
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)  # type: ignore[attr-defined]
            if self._is_not_found_error(exc):
                logger.debug(
                    "[REMOTE_CACHE][MISS] %s (reason=%s)", remote_key, self._describe_error(exc)
                )
                with self._missing_remote_keys_lock:
                    self._missing_remote_keys.add(remote_key)
                # In S3 mode, we intentionally leave no local cache on a miss to force fresh fetch.
                if local_path.exists():
                    try:
                        local_path.unlink()
                    except Exception:
                        pass
                try:
                    marker_path = local_path.with_suffix(local_path.suffix + ".s3key")
                    if marker_path.exists():
                        marker_path.unlink()
                except Exception:
                    pass
                with self._stats_lock:
                    self._stats["misses"] += 1.0
                _telemetry_cache("miss", payload)
                return False
            raise

    def on_local_update(
        self,
        local_path: Path,
        payload: Optional[Dict[str, object]] = None,
        remote_relative: Optional[str] = None,
    ) -> bool:
        if not self.enabled or self.mode != CacheMode.S3_READWRITE:
            return False

        if not isinstance(local_path, Path):
            local_path = Path(local_path)

        if not local_path.exists():
            logger.warning(
                "[REMOTE_CACHE][UPLOAD_SKIP] Local file %s does not exist.", local_path.as_posix()
            )
            return False

        remote_key = self.remote_key_for(local_path, payload, remote_relative=remote_relative)
        if remote_key is None:
            return False

        client = self._get_client()
        started = time.perf_counter()
        is_mergeable_parquet = bool(
            isinstance(payload, dict)
            and (payload.get("provider") == "ibkr"
                 or (payload.get("provider") == "ccxt" and payload.get("kind") == "funding"))
            and local_path.suffix.lower() == ".parquet"
        )
        if (
            is_mergeable_parquet
            and hasattr(client, "get_object")
            and hasattr(client, "put_object")
        ):
            self._conditional_upload_parquet(
                client=client,
                local_path=local_path,
                remote_key=remote_key,
            )
        else:
            client.upload_file(str(local_path), self._settings.bucket, remote_key)
        elapsed = time.perf_counter() - started
        uploaded_bytes = 0
        try:
            uploaded_bytes = local_path.stat().st_size
        except Exception:
            uploaded_bytes = 0
        logger.debug(
            "[REMOTE_CACHE][UPLOAD] %s <- %s", remote_key, local_path.as_posix()
        )
        # Persist a tiny marker so future runs can reuse the file without an extra S3 roundtrip,
        # as long as the remote key (including cache version) matches.
        try:
            marker_path = local_path.with_suffix(local_path.suffix + ".s3key")
            marker_tmp = marker_path.with_suffix(marker_path.suffix + ".tmp")
            marker_path.parent.mkdir(parents=True, exist_ok=True)
            marker_tmp.write_text(remote_key, encoding="utf-8")
            os.replace(marker_tmp, marker_path)
        except Exception:
            pass
        with self._stats_lock:
            self._stats["uploads"] += 1.0
            self._stats["upload_s"] += float(elapsed)
            self._stats["upload_bytes"] += float(uploaded_bytes)
        _telemetry_cache("upload", payload, nbytes=uploaded_bytes, seconds=elapsed)
        return True

    def _conditional_upload_parquet(
        self,
        *,
        client: object,
        local_path: Path,
        remote_key: str,
    ) -> None:
        """Upload shared parquet without allowing a stale writer to erase newer rows."""
        local_bytes = local_path.read_bytes()
        with self._remote_etags_lock:
            etag = self._remote_etags.get(remote_key)

        if etag is None:
            with self._missing_remote_keys_lock:
                known_missing = remote_key in self._missing_remote_keys
            if not known_missing:
                try:
                    remote_bytes, etag = self._download_object_bytes(client, remote_key)
                    local_bytes = self._merge_parquet_bytes(remote_bytes, local_bytes)
                    local_path.write_bytes(local_bytes)
                except Exception as exc:
                    if not self._is_not_found_error(exc):
                        raise

        for _attempt in range(3):
            conditions = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
            try:
                response = client.put_object(
                    Bucket=self._settings.bucket,
                    Key=remote_key,
                    Body=local_bytes,
                    **conditions,
                )
                new_etag = response.get("ETag") if isinstance(response, dict) else None
                if isinstance(new_etag, str) and new_etag:
                    with self._remote_etags_lock:
                        self._remote_etags[remote_key] = new_etag
                with self._missing_remote_keys_lock:
                    self._missing_remote_keys.discard(remote_key)
                return
            except Exception as exc:
                if not self._is_precondition_failed_error(exc):
                    raise
                remote_bytes, etag = self._download_object_bytes(client, remote_key)
                local_bytes = self._merge_parquet_bytes(remote_bytes, local_bytes)
                local_path.write_bytes(local_bytes)

        raise RuntimeError(
            f"Remote parquet cache changed repeatedly while updating key={remote_key!r}"
        )

    def _download_object_bytes(self, client: object, remote_key: str) -> tuple[bytes, Optional[str]]:
        response = client.get_object(Bucket=self._settings.bucket, Key=remote_key)
        body = response.get("Body")
        if body is None:
            raise RuntimeError(f"S3 get_object missing Body for key={remote_key!r}")
        try:
            payload = body.read()
        finally:
            try:
                body.close()
            except Exception:
                pass
        etag = response.get("ETag")
        return payload, etag if isinstance(etag, str) and etag else None

    @staticmethod
    def _merge_parquet_bytes(remote_bytes: bytes, local_bytes: bytes) -> bytes:
        import pandas as pd

        remote = pd.read_parquet(io.BytesIO(remote_bytes))
        local = pd.read_parquet(io.BytesIO(local_bytes))
        merged = pd.concat([remote, local], axis=0).sort_index(kind="mergesort")
        if "missing" in merged.columns:
            missing = merged["missing"].fillna(False).astype(bool)
            real_indexes = merged.index[~missing]
            if len(real_indexes):
                merged = merged[~(missing & merged.index.isin(real_indexes))]
        merged = merged[~merged.index.duplicated(keep="last")]
        output = io.BytesIO()
        merged.to_parquet(output)
        return output.getvalue()

    def stats_snapshot(self) -> Dict[str, float]:
        """Return a copy of the current in-process stats (numbers only; safe for logs)."""
        with self._stats_lock:
            return dict(self._stats)

    def log_summary(self) -> None:
        """Emit a single INFO line describing cache hydration/upload cost for this run."""
        if not self.enabled:
            return
        snap = self.stats_snapshot()
        settings = self._settings
        if not settings:
            return
        logger.info(
            "[REMOTE_CACHE][SUMMARY] mode=%s bucket=%s prefix=%s version=%s "
            "downloads=%d misses=%d local_reuse=%d inprocess_reuse=%d download_bytes=%d download_s=%.3f "
            "uploads=%d upload_bytes=%d upload_s=%.3f fallback_hits=%d fallback_bytes=%d",
            settings.mode,
            settings.bucket,
            settings.prefix,
            settings.version,
            int(snap.get("downloads", 0.0)),
            int(snap.get("misses", 0.0)),
            int(snap.get("local_reuse", 0.0)),
            int(snap.get("inprocess_reuse", 0.0)),
            int(snap.get("download_bytes", 0.0)),
            float(snap.get("download_s", 0.0)),
            int(snap.get("uploads", 0.0)),
            int(snap.get("upload_bytes", 0.0)),
            float(snap.get("upload_s", 0.0)),
            int(snap.get("fallback_hits", 0.0)),
            int(snap.get("fallback_bytes", 0.0)),
        )

    def remote_key_for(
        self,
        local_path: Path,
        payload: Optional[Dict[str, object]] = None,
        remote_relative: Optional[str] = None,
    ) -> Optional[str]:
        """Remote key for a local cache file.

        By default the key mirrors the file's path under the LumiBot cache root. A caller whose
        files live elsewhere (for example a provider with its own cache folder) passes
        ``remote_relative``: a provider-style key such as ``sec/companyfacts/CIK0000320193.json``.
        It must describe the data only, never a user, account or strategy.
        """
        if not self.enabled:
            return None

        if not isinstance(local_path, Path):
            local_path = Path(local_path)

        if remote_relative:
            relative = str(remote_relative).strip("/")
            if not relative or ".." in relative.split("/"):
                return None
        else:
            raw_root = str(LUMIBOT_CACHE_FOLDER)
            cached_root = getattr(self, "_resolved_cache_root_entry", None)
            if cached_root is None or cached_root[0] != raw_root:
                norm_raw_root = os.path.normpath(os.path.abspath(raw_root))
                resolved_root_path = Path(raw_root).resolve()
                resolved_root_str = str(resolved_root_path)
                cached_root = (raw_root, norm_raw_root, resolved_root_str, resolved_root_path)
                self._resolved_cache_root_entry = cached_root
            _, norm_raw_root, resolved_root_str, resolved_root_path = cached_root
            # Fast path avoids repeated PosixPath.resolve() realpath syscalls (measured 8.3s / 349 calls on Fargate)
            # whenever local_path is already lexically inside the cache root without '..' traversal.
            raw_local = os.path.normpath(os.path.abspath(str(local_path)))
            rel_posix = None
            for root_prefix in (resolved_root_str, norm_raw_root):
                prefix_with_sep = root_prefix if root_prefix.endswith(os.sep) else root_prefix + os.sep
                if raw_local.startswith(prefix_with_sep):
                    rel_part = raw_local[len(prefix_with_sep):]
                    if rel_part and not os.path.islink(local_path):
                        rel_posix = rel_part.replace(os.sep, "/")
                        break
            if rel_posix is not None:
                relative = rel_posix
            else:
                try:
                    relative = local_path.resolve().relative_to(resolved_root_path).as_posix()
                except ValueError:
                    logger.debug(
                        "[REMOTE_CACHE][SKIP] %s is outside the cache root.", local_path.as_posix()
                    )
                    return None

        components = [
            self._settings.prefix if self._settings and self._settings.prefix else None,
            self._settings.version if self._settings else None,
            relative,
        ]
        sanitized = [c.strip("/") for c in components if c]
        remote_key = "/".join(sanitized)
        return remote_key

    def _get_client(self):
        if not self.enabled:
            raise RuntimeError("Remote cache manager is disabled.")

        if self._client is None:
            with self._client_lock:
                if self._client is None:
                    if self._client_factory:
                        client = self._client_factory(self._settings)
                    else:
                        client = self._create_s3_client()
                    if self._settings and self._settings.fallback_bucket:
                        client = _FallbackReadClient(client, self._settings, self)
                    self._client = client
        return self._client

    def _create_s3_client(self):
        try:
            import boto3  # type: ignore
            from botocore.config import Config  # type: ignore
        except ImportError as exc:  # pragma: no cover - exercised when boto3 missing
            raise RuntimeError(
                "S3 cache backend requires boto3. Install it or disable the remote cache."
            ) from exc

        # IMPORTANT: boto3/urllib3 defaults can appear to "hang forever" under certain network
        # failure modes (stalled DNS, stalled TCP, etc). In production backtests we prefer bounded
        # waits + retries so a single cache upload cannot wedge an entire backtest.
        #
        # These defaults are conservative for intra-region S3 (small parquet chunks, many calls):
        # - 5s connect timeout, 60s read timeout per request/part
        # - standard retry with capped attempts
        client_config = Config(
            connect_timeout=5,
            read_timeout=60,
            retries={"max_attempts": 8, "mode": "standard"},
            max_pool_connections=50,
        )

        session = boto3.session.Session(
            aws_access_key_id=self._settings.access_key_id,
            aws_secret_access_key=self._settings.secret_access_key,
            aws_session_token=self._settings.session_token,
            region_name=self._settings.region,
        )
        return session.client("s3", config=client_config)

    @staticmethod
    def _is_not_found_error(exc: Exception) -> bool:
        # Prefer botocore error codes if available
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            error = response.get("Error") or {}
            code = error.get("Code")
            if isinstance(code, str) and code in _StubbedS3ErrorCodes.NOT_FOUND:
                return True

        # Handle stubbed errors (FileNotFoundError or message-based)
        if isinstance(exc, FileNotFoundError):
            return True

        message = str(exc)
        for token in _StubbedS3ErrorCodes.NOT_FOUND:
            if token in message:
                return True
        return False

    @staticmethod
    def _is_precondition_failed_error(exc: Exception) -> bool:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            error = response.get("Error") or {}
            code = str(error.get("Code") or "")
            if code in {"412", "PreconditionFailed", "ConditionalRequestConflict"}:
                return True
        message = str(exc)
        return "PreconditionFailed" in message or "precondition" in message.lower()

    @staticmethod
    def _describe_error(exc: Exception) -> str:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            error = response.get("Error") or {}
            code = error.get("Code")
            message = error.get("Message")
            return f"{code}: {message}" if code or message else "unknown"
        return str(exc)


_MANAGER_LOCK = threading.Lock()
_MANAGER_INSTANCE: Optional[BacktestCacheManager] = None


def get_backtest_cache() -> BacktestCacheManager:
    global _MANAGER_INSTANCE
    if _MANAGER_INSTANCE is None:
        with _MANAGER_LOCK:
            if _MANAGER_INSTANCE is None:
                settings = BacktestCacheSettings.from_env(CACHE_REMOTE_CONFIG)
                _MANAGER_INSTANCE = BacktestCacheManager(settings)
    return _MANAGER_INSTANCE


def reset_backtest_cache_manager(for_testing: bool = False) -> None:
    """Reset the cached manager instance (intended for unit tests)."""
    global _MANAGER_INSTANCE
    with _MANAGER_LOCK:
        _MANAGER_INSTANCE = None
        if not for_testing:
            logger.debug("[REMOTE_CACHE] Manager reset requested.")
