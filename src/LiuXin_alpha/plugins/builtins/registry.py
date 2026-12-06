"""
Assemble the complete built-in plugin compatibility registry.

Importing this explicit composition module loads the bundled providers and builds
``plugins`` from shared file providers plus application-only families. The package
initializer deliberately does not.

Example:
    Exercise   init   through a consuming regression::

        python -m pytest -q tests/plugins/test_plugin_base.py
"""

# Todo: Make sure all MD extractors can cope with a file or path being passed in

from liuxin_alpha_plugins.availability import import_failed, observe

from LiuXin_alpha.file_formats.plugin_defaults import (
    builtin_plugins as file_builtin_plugins,
)
from LiuXin_alpha.utils.logging import default_log

try:
    from LiuXin_alpha.plugins.builtins.device_drivers import get_device_driver_plugins
except Exception as e:
    import_failed(
        "LiuXin_alpha.plugins.builtins.device_drivers.get_device_driver_plugins", e
    )
    default_log.log_exception("Failed to import device driver plugins", e, "DEBUG")

    def get_device_driver_plugins():
        """
        Return device driver plugins under the format's safety and compatibility rules.

        Example:
            Exercise get device driver plugins through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return []


from LiuXin_alpha.plugins.builtins.metadata_downloaders import get_web_md_plugins

try:
    from LiuXin_alpha.library.catalogs.bibtex import BIBTEX
    from LiuXin_alpha.library.catalogs.csv_xml import CSV_XML
    from LiuXin_alpha.library.catalogs.epub_mobi import EPUB_MOBI
except Exception as e:
    import_failed("LiuXin_alpha.library.catalogs.csv_xml.CSV_XML", e)
    import_failed("LiuXin_alpha.library.catalogs.bibtex.BIBTEX", e)
    import_failed("LiuXin_alpha.library.catalogs.epub_mobi.EPUB_MOBI", e)
    observe(
        "legacy:catalog-exporters",
        "discovery",
        "unavailable",
        error=e,
        reason="Catalogue exporter implementations are unavailable",
    )
    default_log.log_exception("Failed to import catalog plugins", e, "DEBUG")
    CSV_XML = BIBTEX = EPUB_MOBI = None

try:
    from LiuXin_alpha.metadata.liuxin_plugins.isbn_extractor import ISBNMDInputTransform
    from LiuXin_alpha.metadata.liuxin_plugins.md_synthesizer import (
        SynthesisMDInputTransform,
    )
except Exception as e:
    import_failed(
        "LiuXin_alpha.metadata.liuxin_plugins.md_synthesizer.SynthesisMDInputTransform",
        e,
    )
    import_failed(
        "LiuXin_alpha.metadata.liuxin_plugins.isbn_extractor.ISBNMDInputTransform", e
    )
    default_log.log_exception("Failed to import metadata transform plugins", e, "DEBUG")
    SynthesisMDInputTransform = ISBNMDInputTransform = None

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"

# File providers have one catalogue for both standalone and application hosts.
# Application-only families extend that catalogue below.
plugins = file_builtin_plugins()

# Catalog plugins {{{

for optional_plugin in (CSV_XML, BIBTEX, EPUB_MOBI):
    if optional_plugin is not None:
        plugins.append(optional_plugin)
# }}}

# Device driver plugins {{{

plugins += get_device_driver_plugins()
# }}}

# New metadata download plugins {{{
default_log.info("Beginning get_web_md_plugins")

plugins += get_web_md_plugins()
default_log.info("Finishing get_web_md_plugins")
# }}}

# - LIUXIN PLUGINS START HERE
#
# ----------------------------------------------------------------------------------------------------------------------

# ------------------------------------------------
# - COMPLETE CONVERSION PLUGINS START HERE
# ------------------------------------------------


# ------------------------------------------------
# - METADATA SYNTHESIS PLUGINS START HERE
# ------------------------------------------------

for optional_plugin in (SynthesisMDInputTransform, ISBNMDInputTransform):
    if optional_plugin is not None:
        plugins.append(optional_plugin)

default_log.info("")

# ----------------------------------------------------------------------------------------------------------------------
#
# - TEST SUITE STARTS HERE
#
# ----------------------------------------------------------------------------------------------------------------------
