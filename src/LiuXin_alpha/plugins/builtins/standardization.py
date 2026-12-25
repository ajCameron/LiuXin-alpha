"""
Register built-in metadata-standardization plugins.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise standardization through a consuming regression::

        python -m pytest -q tests/plugins/test_plugin_base.py
"""

from __future__ import unicode_literals

import itertools
import re
import uuid
from copy import deepcopy

from LiuXin_alpha.constants import name_prefixes, name_suffixes
from LiuXin_alpha.errors import InputIntegrityError
from LiuXin_alpha.metadata.author_names import author_to_author_sort
from LiuXin_alpha.metadata.standardization import ALL_DROP_CHARACTERS, LITTLE_WORDS
from LiuXin_alpha.utils.language_tools.icu import lower as icu_lower
from LiuXin_alpha.utils.libraries.liuxin_six import dict_iteritems as iteritems
from LiuXin_alpha.utils.libraries.liuxin_six import six_unicode
from LiuXin_alpha.utils.localization import trans as _
from LiuXin_alpha.utils.logging import default_log
from LiuXin_alpha.utils.storage.local.filenames import ascii_filename

try:
    from past.builtins import basestring
except ModuleNotFoundError:
    basestring = str


def sanitize_object_names(target_name):
    """
    Makes a name safe for actually writing to all operating systems.

    Example:
        Exercise sanitize object names through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param target_name: Value supplied for target name under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    target_name = deepcopy(target_name)
    return target_name.replace(":", "-")


from LiuXin_alpha_plugins.standardization import (
    TitleFingerprintBase as _SDKTitlePhashHandler,
)


class TitlePhashHandler(_SDKTitlePhashHandler):
    """Host policy binding for the SDK-owned TitleFingerprintBase."""

    little_words = LITTLE_WORDS
    drop_characters = ALL_DROP_CHARACTERS
    lower = staticmethod(icu_lower)
    input_error = InputIntegrityError
    log = default_log
    ascii_filename = staticmethod(ascii_filename)
    author_to_author_sort = staticmethod(author_to_author_sort)
    drop_strings = set([])
    for short, full in iteritems(name_prefixes):
        new_short = icu_lower(short).replace(".", "").replace(",", "")
        new_full = icu_lower(full).replace(".", "").replace(",", "")
        new_short_set = set([s for s in new_short.split(" ")])
        new_full_set = set([s for s in new_full.split(" ")])
        drop_strings.update(new_short_set)
        drop_strings.update(new_full_set)
    for short, full in iteritems(name_suffixes):
        new_short = icu_lower(short).replace(".", "").replace(",", "")
        new_full = icu_lower(full).replace(".", "").replace(",", "")
        new_short_set = set([s for s in new_short.split(" ")])
        new_full_set = set([s for s in new_full.split(" ")])
        drop_strings.update(new_short_set)
        drop_strings.update(new_full_set)

    @classmethod
    def creator_standardize(cls, creator_string):
        """
        Standardize a name with the selected creator-standardization provider.
        Obtain this handler through plugins.application.title_phash_handler()
        so its creator callback is bound before use.

        Example:
            Exercise TitlePhashHandler.creator standardize through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param creator_string: Value supplied for creator string under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return CreatorStandardize.standardize_creator(creator_string)


from LiuXin_alpha_plugins.standardization import (
    CreatorStandardizerBase as _SDKCreatorStandardize,
)


class CreatorStandardize(_SDKCreatorStandardize):
    """Host policy binding for the SDK-owned CreatorStandardizerBase."""

    little_words = LITTLE_WORDS
    drop_characters = ALL_DROP_CHARACTERS
    lower = staticmethod(icu_lower)
    input_error = InputIntegrityError
    log = default_log
    ascii_filename = staticmethod(ascii_filename)
    author_to_author_sort = staticmethod(author_to_author_sort)


from LiuXin_alpha_plugins.standardization import (
    NameGeneratorBase as _SDKBaseNameGenerator,
)


class BaseNameGenerator(_SDKBaseNameGenerator):
    """Host policy binding for the SDK-owned NameGeneratorBase."""

    little_words = LITTLE_WORDS
    drop_characters = ALL_DROP_CHARACTERS
    lower = staticmethod(icu_lower)
    input_error = InputIntegrityError
    log = default_log
    ascii_filename = staticmethod(ascii_filename)
    author_to_author_sort = staticmethod(author_to_author_sort)
