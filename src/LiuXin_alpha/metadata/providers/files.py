"""Read configured local collections through immutable source-owned indexes."""

import hashlib
import io
import json
import mimetypes
import os
import stat
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, cast

from liuxin_alpha_plugins.providers.api import (
    ExternalAssetDescriptor,
    ExternalDigest,
    ExternalIdentifier,
    ExternalLocation,
    MetadataClaim,
    ProviderAssetRef,
    ProviderAssetStream,
    ProviderRecordRef,
    ProviderUnavailable,
    SourceRecord,
)
from liuxin_alpha_plugins.providers.index import IndexedProvider, build_index

DEFAULT_EXTENSIONS = frozenset(
    {
        "epub",
        "kepub",
        "pdf",
        "mobi",
        "azw",
        "azw3",
        "fb2",
        "docx",
        "odt",
        "rtf",
        "txt",
        "html",
        "htmlz",
        "cbz",
        "cbr",
    }
)


class MetadataStream:
    """Give legacy readers a harmless display filename while retaining the pinned FD."""

    def __init__(self, stream: BinaryIO, filename: str) -> None:
        self.stream, self.name = stream, filename

    def __getattr__(self, name: str) -> Any:
        return getattr(self.stream, name)


def embedded_cover(metadata: Any) -> tuple[str, bytes] | None:
    value = (
        metadata.get("cover_data")
        if isinstance(metadata, Mapping)
        else getattr(metadata, "cover_data", None)
    )
    if (
        isinstance(value, (tuple, list))
        and len(value) == 2
        and isinstance(value[0], str)
        and isinstance(value[1], bytes)
        and value[1]
    ):
        if len(value[1]) > 16 * 1024 * 1024:
            raise ProviderUnavailable(
                "Embedded cover exceeds the metadata asset limit."
            )
        return value[0], value[1]
    return None


def file_revision(info: os.stat_result) -> str:
    """Capture observable file identity; this is not a cryptographic content hash."""
    return json.dumps(
        [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns],
        separators=(",", ":"),
    )


@contextmanager
def open_confined(root: Path, relative: str) -> Generator[BinaryIO]:
    """Open a regular file below a configured root without following symlinks."""
    parts = PurePosixPath(relative).parts
    if (
        not parts
        or PurePosixPath(relative).is_absolute()
        or any(p in (".", "..") or "\\" in p or ":" in p for p in parts)
    ):
        raise ProviderUnavailable("Invalid source-relative path.")
    root = root.resolve(strict=True)
    descriptors: list[int] = []
    try:
        if os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW"):
            directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            descriptors.append(directory)
            for part in parts[:-1]:
                directory = os.open(
                    part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory
                )
                descriptors.append(directory)
            fd = os.open(
                parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
            )
        else:
            target = root.joinpath(*parts)
            for parent in (target, *target.parents):
                if parent == root:
                    break
                if parent.is_symlink():
                    raise ProviderUnavailable("Source symlinks are not followed.")
            if not target.resolve(strict=True).is_relative_to(root):
                raise ProviderUnavailable("Source path escapes its configured root.")
            fd = os.open(target, os.O_RDONLY | getattr(os, "O_BINARY", 0))
            if os.name == "nt":
                import ctypes
                import msvcrt

                buffer = ctypes.create_unicode_buffer(32768)
                function = ctypes.windll.kernel32.GetFinalPathNameByHandleW  # type: ignore[attr-defined]
                function.argtypes = (
                    ctypes.c_void_p,
                    ctypes.c_wchar_p,
                    ctypes.c_uint32,
                    ctypes.c_uint32,
                )
                function.restype = ctypes.c_uint32
                handle = msvcrt.get_osfhandle(fd)  # type: ignore[attr-defined]
                length = function(handle, buffer, len(buffer), 0)
                final = buffer.value
                final = (
                    "\\\\" + final[8:]
                    if final.startswith("\\\\?\\UNC\\")
                    else final.removeprefix("\\\\?\\")
                )
                if (
                    not length
                    or length >= len(buffer)
                    or not Path(final).resolve().is_relative_to(root)
                ):
                    os.close(fd)
                    raise ProviderUnavailable(
                        "Opened source escapes its configured root."
                    )
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ProviderUnavailable("Source asset is not a regular file.")
            yield stream
    except OSError:
        raise ProviderUnavailable("Source file is unavailable or unsafe.") from None
    finally:
        for descriptor in reversed(descriptors):
            os.close(descriptor)


def file_asset(
    root: Path, path: Path, ref: ProviderRecordRef, role: str
) -> ExternalAssetDescriptor:
    relative = path.relative_to(root).as_posix()
    with open_confined(root, relative) as stream:
        info = os.fstat(stream.fileno())
    identity = hashlib.sha256(
        json.dumps([ref.kind, ref.external_id, relative]).encode()
    ).hexdigest()
    return ExternalAssetDescriptor(
        ProviderAssetRef(ref.provider_id, identity),
        ref,
        size_bytes=info.st_size,
        locations=(ExternalLocation("relative-file", relative),),
        suggested_filename=path.name,
        media_type=mimetypes.guess_type(path.name)[0],
        roles=(role,),
        revision=file_revision(info),
    )


class FileCollectionProvider(IndexedProvider):
    """Open only snapshot-advertised files and reject changed source identities."""

    def __init__(self, provider_id: str, catalogue: Path, root: Path) -> None:
        self.root = root.resolve(strict=True)
        super().__init__(provider_id, catalogue, open_asset=True)
        if self.metadata.get("root") != str(self.root):
            self.close()
            raise ProviderUnavailable("Snapshot belongs to another source root.")

    @contextmanager
    def open_asset(self, ref: ProviderAssetRef) -> Generator[ProviderAssetStream]:
        asset = self.get_asset(ref)
        if len(asset.locations) == 1 and asset.locations[0].scheme == "embedded-cover":
            from LiuXin_alpha.metadata.file_sources import get_metadata

            relative = asset.locations[0].locator
            with open_confined(self.root, relative) as stream:
                data = get_metadata(
                    MetadataStream(stream, Path(relative).name),
                    force_type=Path(relative).suffix.lstrip("."),
                )
                cover = embedded_cover(data)
                if (
                    cover is None
                    or hashlib.sha256(cover[1]).hexdigest() != asset.revision
                ):
                    raise ProviderUnavailable("Embedded source cover changed.")
            with io.BytesIO(cover[1]) as stream:
                yield ProviderAssetStream(asset, stream)
            return
        if len(asset.locations) != 1 or asset.locations[0].scheme != "relative-file":
            raise ProviderUnavailable("Invalid indexed file location.")
        with open_confined(self.root, asset.locations[0].locator) as stream:
            if file_revision(os.fstat(stream.fileno())) != asset.revision:
                raise ProviderUnavailable(
                    "Source file changed since snapshot construction."
                )
            try:
                yield ProviderAssetStream(asset, stream)
            finally:
                if file_revision(os.fstat(stream.fileno())) != asset.revision:
                    raise ProviderUnavailable("Source file changed during acquisition.")


def metadata_claims(
    metadata: Any, source_uri: str
) -> tuple[tuple[MetadataClaim, ...], tuple[ExternalIdentifier, ...]]:
    """Preserve source values and repeated fields without bibliographic matching."""
    values: list[MetadataClaim] = []
    identifiers: list[ExternalIdentifier] = []
    fields = {
        "title": "title",
        "authors": "author",
        "publisher": "publisher",
        "tags": "subject",
        "languages": "language",
        "comments": "description",
        "series": "series",
        "series_index": "series_index",
        "rating": "rating",
    }
    for attribute, field in fields.items():
        value = (
            metadata.get(attribute)
            if isinstance(metadata, Mapping)
            else getattr(metadata, attribute, None)
        )
        for item in value if isinstance(value, (list, tuple)) else (value,):
            if type(item) in (str, int, float, bool) and item != "":
                values.append(
                    MetadataClaim(
                        field,
                        cast(str | int | float | bool, item),
                        source_uri=source_uri,
                    )
                )
    raw = (
        metadata.get("identifiers", {})
        if isinstance(metadata, Mapping)
        else getattr(metadata, "identifiers", {})
    )
    for namespace, value in (raw or {}).items():
        if value:
            identifiers.append(ExternalIdentifier(str(namespace).lower(), str(value)))
    return tuple(values), tuple(identifiers)


def build_files(
    provider_id: str,
    options: Mapping[str, object],
    destination: Path,
    *,
    check: Callable[[], None] = lambda: None,
) -> str:
    """Explicitly scan a collection; failed extraction never replaces its index."""
    from LiuXin_alpha.metadata.file_sources import get_metadata

    root = Path(str(options["root"])).resolve(strict=True)
    if destination.resolve().is_relative_to(root):
        raise ValueError("Provider state must be outside the source collection.")
    extensions = options.get("extensions", sorted(DEFAULT_EXTENSIONS))
    if not isinstance(extensions, (list, tuple)) or not all(
        isinstance(v, str) and v.isalnum() for v in extensions
    ):
        raise ValueError("extensions must be a list of file type names.")
    allowed = {str(v).lower() for v in extensions}

    def records() -> Iterable[tuple[SourceRecord, tuple[ExternalAssetDescriptor, ...]]]:
        for directory, directories, filenames in os.walk(root, followlinks=False):
            directories[:] = sorted(
                d for d in directories if not (Path(directory) / d).is_symlink()
            )
            for filename in sorted(filenames):
                check()
                path = Path(directory) / filename
                extension = path.suffix.lower().lstrip(".")
                if extension not in allowed or path.is_symlink():
                    continue
                relative = path.relative_to(root).as_posix()
                ref = ProviderRecordRef(provider_id, "file", relative)
                advertised = [file_asset(root, path, ref, "publication")]
                with open_confined(root, relative) as stream:
                    before = file_revision(os.fstat(stream.fileno()))
                    data = get_metadata(
                        MetadataStream(stream, filename), force_type=extension
                    )
                    primary, ids = metadata_claims(data, "file:" + relative)
                    if (
                        file_revision(os.fstat(stream.fileno())) != before
                        or before != advertised[0].revision
                    ):
                        raise ProviderUnavailable(
                            "Source changed during metadata extraction."
                        )
                collected = list(primary)
                all_ids = list(ids)
                cover = embedded_cover(data)
                if cover is not None:
                    digest = hashlib.sha256(cover[1]).hexdigest()
                    advertised.append(
                        ExternalAssetDescriptor(
                            ProviderAssetRef(
                                provider_id,
                                hashlib.sha256(
                                    (relative + ":cover").encode()
                                ).hexdigest(),
                            ),
                            ref,
                            size_bytes=len(cover[1]),
                            digests=(ExternalDigest("sha256", digest),),
                            locations=(ExternalLocation("embedded-cover", relative),),
                            suggested_filename="cover." + cover[0],
                            media_type=mimetypes.guess_type("cover." + cover[0])[0],
                            roles=("cover",),
                            revision=digest,
                        )
                    )
                for sidecar in dict.fromkeys(
                    (path.with_suffix(".opf"), path.parent / "metadata.opf")
                ):
                    if not sidecar.exists() or sidecar.is_symlink():
                        continue
                    side_asset = file_asset(root, sidecar, ref, "metadata")
                    with open_confined(
                        root, sidecar.relative_to(root).as_posix()
                    ) as stream:
                        side, side_ids = metadata_claims(
                            get_metadata(
                                MetadataStream(stream, sidecar.name), force_type="opf"
                            ),
                            "file:" + sidecar.relative_to(root).as_posix(),
                        )
                        if (
                            file_revision(os.fstat(stream.fileno()))
                            != side_asset.revision
                        ):
                            raise ProviderUnavailable(
                                "Sidecar changed during extraction."
                            )
                    collected.extend(side)
                    all_ids.extend(side_ids)
                    advertised.append(side_asset)
                for cover_path in (
                    path.with_suffix(".jpg"),
                    path.parent / "cover.jpg",
                    path.parent / "cover.png",
                ):
                    if cover_path.is_file() and not cover_path.is_symlink():
                        candidate = file_asset(root, cover_path, ref, "cover")
                        if candidate not in advertised:
                            advertised.append(candidate)
                revision = hashlib.sha256(
                    json.dumps([a.revision for a in advertised]).encode()
                ).hexdigest()
                yield (
                    SourceRecord(
                        ref,
                        tuple(collected),
                        tuple(dict.fromkeys(all_ids)),
                        revision=revision,
                        source_uri="file:" + relative,
                    ),
                    tuple(advertised),
                )

        check()

    return build_index(
        destination, records(), kind="local-files", metadata={"root": str(root)}
    )


@contextmanager
def open_files(
    provider_id: str, options: Mapping[str, object]
) -> Generator[FileCollectionProvider]:
    provider = FileCollectionProvider(
        provider_id, Path(str(options["catalogue"])), Path(str(options["root"]))
    )
    try:
        yield provider
    finally:
        provider.close()
