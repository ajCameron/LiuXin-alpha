"""
Define reusable contracts for conversion input and output plugins.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise conversion through a consuming regression::

        python -m pytest -q tests/plugins/test_plugin_base.py
"""

from __future__ import annotations

import os
import re
import shutil
import typing as _typing

from LiuXin_alpha_plugins.application import current_plugin_services, plugin_services

from LiuXin_alpha.plugins.base import Plugin, _PluginRuntime
from LiuXin_alpha.utils.libraries.liuxin_six import six_unicode
from LiuXin_alpha.utils.libraries.liuxin_six import six_unicode as unicode
from LiuXin_alpha.utils.localization import trans as _
from LiuXin_alpha.utils.storage.local import CurrentDir


def _conversion_InputFormatPlugin_call(
    self: _typing.Self,
    stream: _typing.Any,
    options: _typing.Any,
    file_ext: _typing.Any,
    log: _typing.Any,
    accelerators: _typing.Any,
    output_dir: _typing.Any,
) -> _typing.Any:
    """
    Calls convert with the stream after changing the current working dir to the output_dir.

    Example:
        Exercise InputFormatPlugin.  call   through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param stream: Input or output stream wrapped by the terminal or compatibility
        layer.
    :param options: Value supplied for options under the utility contract.
    :param file_ext: Value supplied for file ext under the utility contract.
    :param log: Value supplied for log under the utility contract.
    :param accelerators: Value supplied for accelerators under the utility contract.
    :param output_dir: Value supplied for output dir under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    try:
        log(f"InputFormatPlugin: {self.name} running")
        if hasattr(stream, "name"):
            log("on", stream.name)
    except:
        pass
    with CurrentDir(output_dir, workaround_temp_folder_permissions=True):
        for x in os.listdir("."):
            shutil.rmtree(x) if os.path.isdir(x) else os.remove(x)
        ret = self.convert(stream, options, file_ext, log, accelerators)
    return ret


from LiuXin_alpha_plugins.conversion import DummyReporter as DummyReporter
from LiuXin_alpha_plugins.conversion import (
    InputFormatPluginBase as _SDKInputFormatPlugin,
)
from LiuXin_alpha_plugins.conversion import LegacyConversionOption as ConversionOption
from LiuXin_alpha_plugins.conversion import OptionRecommendation as OptionRecommendation


class InputFormatPlugin(_SDKInputFormatPlugin, Plugin):
    """Compatibility adapter for the SDK-owned InputFormatPluginBase."""

    def __init__(self: _typing.Self, *args: _typing.Any) -> None:
        with plugin_services(
            current_plugin_services() or _PluginRuntime(CONVERSION_SERVICES)
        ):
            super().__init__(*args)

    type = _("Conversion Input")
    common_options = {
        OptionRecommendation(
            name="input_encoding",
            recommended_value=None,
            level=OptionRecommendation.LOW,
            option_help=_(
                "Specify the character encoding of the input document. If set this option will override any encoding declared by the document itself. Particularly useful for documents that do not declare an encoding or that have erroneous encoding declarations."
            ),
        )
    }


from LiuXin_alpha_plugins.conversion import (
    OutputFormatPluginBase as _SDKOutputFormatPlugin,
)


class OutputFormatPlugin(_SDKOutputFormatPlugin, Plugin):
    """Compatibility adapter for the SDK-owned OutputFormatPluginBase."""

    def __init__(self: _typing.Self, *args: _typing.Any) -> None:
        with plugin_services(
            current_plugin_services() or _PluginRuntime(CONVERSION_SERVICES)
        ):
            super().__init__(*args)

    type = _("Conversion Output")
    common_options = {
        OptionRecommendation(
            name="pretty_print",
            recommended_value=False,
            level=OptionRecommendation.LOW,
            option_help=_(
                "If specified, the output plugin will try to create output that is as human readable as possible. May not have any effect for some output plugins."
            ),
        )
    }


CONVERSION_SERVICES = {
    "conversion_InputFormatPlugin_call": _conversion_InputFormatPlugin_call
}
