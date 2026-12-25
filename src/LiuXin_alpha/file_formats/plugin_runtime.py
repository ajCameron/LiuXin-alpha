"""Select and run file plugins without importing application composition.

Standalone format operations lazily initialize bundled and installed file plugins.
Application hosts may bind their already initialized instances with ``bind_plugins``;
profiles, settings, hooks, and metadata flags then operate on the same instances.
"""

from __future__ import annotations

import functools
import os
import shutil
import sys
import traceback
import typing as _typing
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from threading import RLock, get_ident
from typing import Any, BinaryIO, Self

from LiuXin_alpha.file_formats.conversion.plugin import (
    InputFormatPlugin,
    OutputFormatPlugin,
)
from LiuXin_alpha.file_formats.conversion.profiles import InputProfile, OutputProfile
from LiuXin_alpha.plugins.base import Plugin
from LiuXin_alpha.plugins.configuration import config, is_disabled
from LiuXin_alpha.plugins.configuration import (
    customize_plugin as customize_plugin,
)
from LiuXin_alpha.plugins.configuration import (
    plugin_customization as plugin_customization,
)
from LiuXin_alpha.plugins.file_types import (
    FileTypePlugin,
    MetadataReaderPlugin,
    MetadataWriterPlugin,
)
from LiuXin_alpha.plugins.lifecycle import mutation_scope
from LiuXin_alpha.utils.libraries.liuxin_six import six_unicode
from LiuXin_alpha.utils.logging import default_log

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"

basestring = str
_initialized_plugins: list[Plugin] | None = None
_owned_plugins: tuple[Plugin, ...] = ()
_initialization_lock = RLock()
_building_thread: int | None = None


@contextmanager
def initialization_scope() -> Iterator[None]:
    """Serialize host and standalone startup, allowing same-thread callbacks."""
    with _initialization_lock:
        yield


def _publish_plugins(plugins: Iterable[Plugin]) -> None:
    """Replace dispatch indexes while the initialization lock is held."""
    global _initialized_plugins
    _initialized_plugins = list(plugins)
    reread_filetype_plugins()
    reread_metadata_plugins()


def _retire_plugins(plugins: Iterable[Plugin], retained: Iterable[Plugin] = ()) -> None:
    from LiuXin_alpha.plugins.loading import retire_plugins

    retained_ids = {id(plugin) for plugin in retained}
    retire_plugins(plugin for plugin in plugins if id(plugin) not in retained_ids)


def replace_plugins(
    builder: Callable[[], Iterable[Plugin]],
    *,
    publish: Callable[[tuple[Plugin, ...]], None] | None = None,
    needed: Callable[[], bool] | None = None,
    retire: Callable[[Iterable[Plugin]], None] | None = None,
) -> tuple[Plugin, ...]:
    """Own a new fleet, publish it atomically, then retire superseded instances.

    Cleanup runs outside the registry lock so admitted callbacks can finish.
    Cleanup failure is reported after publication; it does not resurrect the old
    fleet. Failed construction instead restores the previous dispatch snapshot.
    """
    global _initialized_plugins, _owned_plugins, _building_thread
    plugins: tuple[Plugin, ...] = ()
    try:
        with mutation_scope():
            if needed is not None and not needed():
                return tuple(_initialized_plugins or ())
            with _initialization_lock:
                previous, previous_owned = _initialized_plugins, _owned_plugins
                _building_thread = get_ident()
            try:
                plugins = tuple(builder())
                with _initialization_lock:
                    _publish_plugins(plugins)
                    _owned_plugins = plugins
                    if publish is not None:
                        publish(plugins)
            except BaseException:
                with _initialization_lock:
                    _publish_plugins(previous or ())
                    _initialized_plugins = previous
                    _owned_plugins = previous_owned
                raise
            finally:
                _building_thread = None
    except BaseException as error:
        try:
            _retire_plugins(plugins)
        except BaseException as cleanup:
            raise BaseExceptionGroup(
                "Plugin startup and cleanup failed", [error, cleanup]
            ) from None
        raise
    retained_ids = {id(plugin) for plugin in plugins}
    displaced = tuple(
        plugin for plugin in previous_owned if id(plugin) not in retained_ids
    )
    (retire or _retire_plugins)(displaced)
    return plugins


def _ensure_plugins() -> None:
    """Initialize the standalone fleet once without holding a lock during cleanup."""
    with _initialization_lock:
        if _initialized_plugins is not None or _building_thread == get_ident():
            return
    from LiuXin_alpha.file_formats.plugin_defaults import build_plugins

    replace_plugins(build_plugins, needed=lambda: _initialized_plugins is None)


def bind_plugins(
    plugins: Iterable[Plugin],
    *,
    retire: Callable[[Iterable[Plugin]], None] | None = None,
) -> None:
    """Borrow host-owned instances; their owner retains shutdown responsibility."""
    global _owned_plugins
    incoming = tuple(plugins)
    with mutation_scope(), _initialization_lock:
        previous_owned = _owned_plugins
        _publish_plugins(incoming)
        _owned_plugins = ()
    retained_ids = {id(plugin) for plugin in incoming}
    (retire or _retire_plugins)(
        plugin for plugin in previous_owned if id(plugin) not in retained_ids
    )


def reset_plugins() -> None:
    """Detach dispatch and retire owned instances; the next operation composes anew."""
    global _initialized_plugins, _owned_plugins
    with mutation_scope(), _initialization_lock:
        previous_owned = _owned_plugins
        _initialized_plugins = None
        _owned_plugins = ()
        _on_import.clear()
        _on_postimport.clear()
        _on_preprocess.clear()
        _on_postprocess.clear()
        _metadata_readers.clear()
        _metadata_writers.clear()
    _retire_plugins(previous_owned)


def initialized_plugins() -> Iterator[Plugin]:
    """Yield a stable snapshot of active instances without transferring ownership."""
    _ensure_plugins()
    with _initialization_lock:
        plugins = tuple(_initialized_plugins or ())
    yield from plugins


_on_import: dict[str, list[Plugin]] = {}


_on_postimport: dict[str, list[Plugin]] = {}


_on_preprocess: dict[str, list[Plugin]] = {}


_on_postprocess: dict[str, list[Plugin]] = {}


def reread_filetype_plugins() -> None:
    """
    Reload the filetype plugins.

    Example:
        Exercise reread filetype plugins through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """

    _ensure_plugins()
    default_log.info("Starting reread_filetype_plugins")

    global _on_import
    global _on_postimport
    global _on_preprocess
    global _on_postprocess
    _on_import = {}
    _on_postimport = {}
    _on_preprocess = {}
    _on_postprocess = {}

    for plugin in initialized_plugins():
        if isinstance(plugin, _SDKFileTypePlugin):
            for ft in plugin.file_types:
                if plugin.on_import:
                    if ft not in _on_import.keys():  # used to use "has_ket"
                        _on_import[ft] = []
                    _on_import[ft].append(plugin)

                if plugin.on_postimport:
                    if ft not in _on_postimport.keys():
                        _on_postimport[ft] = []
                    _on_postimport[ft].append(plugin)

                if plugin.on_preprocess:
                    if ft not in _on_preprocess.keys():
                        _on_preprocess[ft] = []
                    _on_preprocess[ft].append(plugin)

                if plugin.on_postprocess:
                    if ft not in _on_postprocess.keys():
                        _on_postprocess[ft] = []
                    _on_postprocess[ft].append(plugin)

    default_log.info("Finishing reread_filetype_plugins")


def _run_filetype_plugins(
    path_to_file: str, ft: str = None, occasion: str = "preprocess"
) -> str:
    """
    INTERNAL USE - runs filetype plugins on a given file.

    Example:
        Exercise  run filetype plugins through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param path_to_file: Value supplied for path to file under the utility contract.
    :param ft: Value supplied for ft under the utility contract.
    :param occasion: Value supplied for occasion under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    _ensure_plugins()
    occasion_plugins = {
        "import": _on_import,
        "preprocess": _on_preprocess,
        "postprocess": _on_postprocess,
    }[occasion]

    customization = config["plugin_customization"]

    if ft is None:
        ft = os.path.splitext(path_to_file)[-1].lower().replace(".", "")
    nfp = path_to_file
    for plugin in occasion_plugins.get(ft, []):
        if is_disabled(plugin):
            continue

        # Some file type plugins out there override the output streams with buggy implementations
        oo, oe = sys.stdout, sys.stderr

        with plugin.operation(site_customization=customization.get(plugin.name, "")):
            try:
                nfp = plugin.run(path_to_file)
                if not nfp:
                    nfp = path_to_file
            except Exception:
                print(
                    f"Running file type plugin {plugin.name} failed with traceback:",
                    file=oe,
                )
                traceback.print_exc(file=oe)
            finally:
                sys.stdout, sys.stderr = oo, oe

    def normalized_path(value: str) -> str:
        """Compare hook outputs using the historical platform-normalized path."""
        return os.path.normpath(os.path.normcase(value))

    if occasion == "postprocess" and normalized_path(nfp) != normalized_path(
        path_to_file
    ):
        shutil.copyfile(nfp, path_to_file)
        nfp = path_to_file
    return nfp


run_plugins_on_import = functools.partial(_run_filetype_plugins, occasion="import")


run_plugins_on_preprocess = functools.partial(
    _run_filetype_plugins, occasion="preprocess"
)


run_plugins_on_postprocess = functools.partial(
    _run_filetype_plugins, occasion="postprocess"
)


def run_plugins_on_postimport(db: Any, book_id: int, fmt: str) -> None:
    """
    Runs all the postimport plugins available on the target book.

    Example:
        Exercise run plugins on postimport through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param db: Value supplied for db under the utility contract.
    :param book_id: Value supplied for book id under the utility contract.
    :param fmt: Date, number or template format specification.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """

    _ensure_plugins()
    customization = config["plugin_customization"]
    fmt = fmt.lower()
    for plugin in _on_postimport.get(fmt, []):
        if is_disabled(plugin):
            continue
        with plugin.operation(site_customization=customization.get(plugin.name, "")):
            try:
                plugin.postimport(book_id, fmt, db)
            except Exception:
                print(f"Running file type plugin {plugin.name} failed with traceback:")
                traceback.print_exc()


run_plugins_on_postadd = run_plugins_on_postimport


def input_profiles() -> Iterator[InputProfile]:
    """
    Yield all input profiles.

    Example:
        Exercise input profiles through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: An iterator yielding the normalized values described above.
    """

    for plugin in initialized_plugins():
        if isinstance(plugin, _SDKInputProfile):
            yield plugin


def output_profiles() -> Iterator[OutputProfile]:
    """
    Yield all the output profiles.

    Example:
        Exercise output profiles through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: An iterator yielding the normalized values described above.
    """
    for plugin in initialized_plugins():
        if isinstance(plugin, _SDKOutputProfile):
            yield plugin


_metadata_readers: dict[str, list[MetadataReaderPlugin]] = {}


_metadata_writers: dict[str, list[MetadataWriterPlugin]] = {}


def reread_metadata_plugins() -> None:
    """
    Read the metadata IO plugins.

    Example:
        Exercise reread metadata plugins through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """

    _ensure_plugins()

    default_log.info("About to start reread_metadata_plugins")

    global _metadata_readers
    global _metadata_writers
    _metadata_readers = {}
    _metadata_writers = {}
    for plugin in initialized_plugins():
        if isinstance(plugin, _SDKMetadataReaderPlugin):
            for ft in plugin.file_types:
                if ft not in _metadata_readers.keys():
                    _metadata_readers[ft] = []
                _metadata_readers[ft].append(plugin)
        elif isinstance(plugin, _SDKMetadataWriterPlugin):
            for ft in plugin.file_types:
                if ft not in _metadata_writers.keys():
                    _metadata_writers[ft] = []
                _metadata_writers[ft].append(plugin)

    default_log.info("Finishing reread_metadata_plugins")


def metadata_readers() -> set[MetadataReaderPlugin]:
    """
    Return a set of all the metadata reader plugins.

    Example:
        Exercise metadata readers through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    _ensure_plugins()
    ans = set([])
    for plugins in _metadata_readers.values():
        for plugin in plugins:
            ans.add(plugin)
    return ans


def metadata_writers() -> set[MetadataWriterPlugin]:
    """
    Return a set of the metadata writer plugins.

    Example:
        Exercise metadata writers through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    _ensure_plugins()
    ans = set([])
    for plugins in _metadata_writers.values():
        for plugin in plugins:
            ans.add(plugin)
    return ans


class _MetadataFlag:
    """A nestable option inherited within a context, isolated from other callers."""

    def __init__(self: Self) -> None:
        self._depth: ContextVar[int] = ContextVar(type(self).__name__, default=0)

    def __enter__(self: Self) -> None:
        self._depth.set(self._depth.get() + 1)

    def __exit__(self: Self, *args: Any) -> None:
        depth = self._depth.get()
        if depth == 0:
            raise RuntimeError("Metadata flag exited without a matching entry.")
        self._depth.set(depth - 1)

    @property
    def enabled(self: Self) -> bool:
        return self._depth.get() > 0


class QuickMetadata(_MetadataFlag):
    """Request a quick read within this context and its nested calls."""

    quick = property(lambda self: self.enabled)


class ApplyNullMetadata(_MetadataFlag):
    """Permit empty metadata values within this context and its nested calls."""

    apply_null = property(lambda self: self.enabled)


class ForceIdentifiers(_MetadataFlag):
    """Replace identifiers within this context and its nested calls."""

    force_identifiers = property(lambda self: self.enabled)


quick_metadata = QuickMetadata()
apply_null_metadata = ApplyNullMetadata()
force_identifiers = ForceIdentifiers()


def get_file_type_metadata(
    stream: BinaryIO | str | os.PathLike, ftype: str, calibre: bool = False
) -> _typing.Any:
    """
    Get metadata from a stream of ftype.

    Example:
        Exercise get file type metadata through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param stream: Input or output stream wrapped by the terminal or compatibility
        layer.
    :param ftype: Value supplied for ftype under the utility contract.
    :param calibre: Value supplied for calibre under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    _ensure_plugins()
    from LiuXin_alpha.metadata.containers.calibre_like_book_metadata import (
        CalibreLikeLiuXinBookMetaData as MetaInformation,
    )

    # Ensure that the method returns a mi object - come what may.
    mi = MetaInformation(None, None)

    # If the method has been given a string instead of a stream checks to see if that file exists and then opens it as a
    # stream - if it's been fed a stream then proceed
    if isinstance(stream, basestring) or isinstance(stream, os.PathLike):
        if os.path.exists(stream):
            info_str = (
                "get_file_type_metadata passed a file path in place of a stream.\n"
            )
            info_str += "location exists - opening for reading.\n"
            info_str += "stream: " + six_unicode(stream)
            default_log.info(info_str)
            stream = open(stream)
        else:
            info_str = (
                "get_file_type_metadata passed a file path in place of a stream.\n"
            )
            info_str += "location doesn't exist - aborting.\n"
            info_str += "stream: " + six_unicode(stream)
            default_log.info(info_str)
            return mi

    ftype = ftype.lower().strip()
    if ftype in _metadata_readers.keys():
        for plugin in _metadata_readers[ftype]:
            if not is_disabled(plugin):
                with plugin.operation(quick=quick_metadata.quick):
                    try:
                        if hasattr(stream, "seek"):
                            stream.seek(0)
                        mi = plugin.get_metadata(stream, ftype.lower().strip())
                        break
                    except Exception:
                        traceback.print_exc()
                        continue

    if calibre:
        return mi.to_calibre()
    return mi


def _record_for_writer(plugin: Any, mi: Any) -> Any:
    """
    Give a writer whose format has one field for tags and subjects the subjects among the tags.

    The record passed in is not changed. A plugin that sets ``writes_subjects`` gets
    the record as it is. LiuXin's built-in writers fold the subjects themselves too,
    so they write the same when called directly; folding twice changes nothing.

    Example:
        >>> from LiuXin_alpha.metadata.book.base import calibreMetadata
        >>> book = calibreMetadata("Example")
        >>> book.tags, book.subjects = ["to-read"], ["Sea stories"]
        >>> given = _record_for_writer(object(), book)
        >>> given.tags, given.subjects, book.tags
        (['to-read', 'Sea stories'], [], ['to-read'])


    :param plugin: The writer plugin.
    :param mi: The record to write.
    :return: The record the plugin should get.
    """
    if getattr(plugin, "writes_subjects", False):
        return mi
    from LiuXin_alpha.metadata.book.base import subjects_among_tags

    return subjects_among_tags(mi)


def set_file_type_metadata(
    stream: BinaryIO,
    mi: _typing.Any,
    ftype: str,
    report_error: Callable[[Any, str, str], None] | None = None,
) -> None:
    """
    Write MetaData into the file of the given type.

    Example:
        Exercise set file type metadata through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param stream: Input or output stream wrapped by the terminal or compatibility
        layer.
    :param mi: Metadata object exposed to the template function.
    :param ftype: Value supplied for ftype under the utility contract.
    :param report_error: Value supplied for report error under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """

    _ensure_plugins()
    ftype = ftype.lower().strip()

    # There should only be one plugin to write metadata to each file type
    if ftype in _metadata_writers.keys():
        for plugin in _metadata_writers[ftype]:
            if not is_disabled(plugin):
                with plugin.operation(
                    apply_null=apply_null_metadata.apply_null,
                    force_identifiers=force_identifiers.force_identifiers,
                ):
                    try:
                        plugin.set_metadata(
                            stream,
                            _record_for_writer(plugin, mi),
                            ftype.lower().strip(),
                        )
                        break
                    except Exception:
                        if report_error is None:
                            from LiuXin_alpha.utils.logging import prints

                            prints(
                                "Failed to set metadata for the",
                                ftype.upper(),
                                "format of:",
                                getattr(mi, "title", ""),
                                file=sys.stderr,
                            )
                            traceback.print_exc()
                        else:
                            report_error(mi, ftype, traceback.format_exc())


def can_set_metadata(ftype: str) -> bool:
    """
    Can metadata be set for this particular file type?.

    Example:
        Exercise can set metadata through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param ftype: Value supplied for ftype under the utility contract.
    :return: True when the documented condition holds; otherwise False.
    """

    _ensure_plugins()
    ftype = ftype.lower().strip()

    for plugin in _metadata_writers.get(ftype, ()):
        if not is_disabled(plugin):
            return True

    return False


def input_format_plugins() -> Iterator[InputFormatPlugin]:
    """
    Iterator for the input format plugins

    Example:
        Exercise input format plugins through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: An iterator yielding the normalized values described above.
    """
    for plugin in initialized_plugins():
        if isinstance(plugin, _SDKInputFormatPlugin):
            yield plugin


def plugin_for_input_format(fmt: str) -> Plugin | None:
    """
    Get the plugin associated with the given input format.

    Example:
        Exercise plugin for input format through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param fmt: Date, number or template format specification.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    customization = config["plugin_customization"]
    for plugin in input_format_plugins():
        if fmt.lower() in plugin.file_types:
            plugin.site_customization = customization.get(plugin.name, None)
            return plugin


def all_input_formats() -> set[str]:
    """
    Returns a set of all the formats' calibre can read - disabled or not.

    Example:
        Exercise all input formats through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    formats = set([])
    for plugin in input_format_plugins():
        for fmt in plugin.file_types:
            formats.add(fmt)
    return formats


def available_input_formats() -> set[str]:
    """
    Returns a set of the currently available input formats.

    Example:
        Exercise available input formats through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    formats = set([])
    for plugin in input_format_plugins():
        if not is_disabled(plugin):
            for fmt in plugin.file_types:
                formats.add(fmt)
    formats.add("zip"), formats.add("rar")
    return formats


def output_format_plugins() -> Iterator[OutputFormatPlugin]:
    """
    An iterator over all the output format plugins.

    Example:
        Exercise output format plugins through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: An iterator yielding the normalized values described above.
    """
    for plugin in initialized_plugins():
        if isinstance(plugin, _SDKOutputFormatPlugin):
            yield plugin


def plugin_for_output_format(fmt: str) -> Plugin | None:
    """
    Returns a output format plugin for the requested format.

    Example:
        Exercise plugin for output format through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param fmt: Date, number or template format specification.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    customization = config["plugin_customization"]
    for plugin in output_format_plugins():
        if fmt.lower() == plugin.file_type:
            plugin.site_customization = customization.get(plugin.name, None)
            return plugin


def available_output_formats() -> set[str]:
    """
    Returns a set of all available output formats.

    Example:
        Exercise available output formats through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    formats = set([])
    for plugin in output_format_plugins():
        if not is_disabled(plugin):
            formats.add(plugin.file_type)
    return formats


def run_import_plugins(
    path_or_stream: str | os.PathLike[str] | BinaryIO, fmt: str
) -> str:
    """Run file-import hooks for a path or a binary stream.

    Streams are rewound and copied to a persistent temporary file with the
    supplied format extension; the returned path belongs to the caller. Path
    inputs are passed to the hooks directly. This does not start application plugins.
    """
    from LiuXin_alpha.utils.ptempfiles import PersistentTemporaryFile

    fmt = fmt.lower()
    if hasattr(path_or_stream, "seek"):
        path_or_stream.seek(0)
        pt = PersistentTemporaryFile("_import_plugin." + fmt)
        shutil.copyfileobj(path_or_stream, pt, 1024**2)
        pt.close()
        path = pt.name
    else:
        path = path_or_stream
    return run_plugins_on_import(path)


from LiuXin_alpha_plugins.conversion import (
    InputFormatPluginBase as _SDKInputFormatPlugin,
)
from LiuXin_alpha_plugins.conversion import (
    OutputFormatPluginBase as _SDKOutputFormatPlugin,
)
from LiuXin_alpha_plugins.file_hooks import FileTypePluginBase as _SDKFileTypePlugin
from LiuXin_alpha_plugins.file_hooks import (
    MetadataReaderPluginBase as _SDKMetadataReaderPlugin,
)
from LiuXin_alpha_plugins.file_hooks import (
    MetadataWriterPluginBase as _SDKMetadataWriterPlugin,
)
from LiuXin_alpha_plugins.profiles import InputProfileBase as _SDKInputProfile
from LiuXin_alpha_plugins.profiles import OutputProfileBase as _SDKOutputProfile
