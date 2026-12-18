"""Exercise native Python text and borrowed streams through the real date parser."""

from datetime import UTC, datetime
from io import StringIO

import pytest

from LiuXin_alpha.utils.date import parse_date
from LiuXin_alpha.utils.libraries.liuxin_dateutil.parser import parse


@pytest.mark.parametrize("text", ["2020-05-06T12:00:00Z", "2020-05-06T14:00:00+02:00"])
def test_native_text_parses_without_a_stream_wrapper(text):
    """
    Accept native timestamp strings through the installed parser.

    :param text: UTC or offset timestamp representing the same instant.
    :return: None; normalized instants compare equally.
    """
    assert parse_date(text, assume_utc=True) == datetime(2020, 5, 6, 12, tzinfo=UTC)


def test_borrowed_text_stream_still_parses_and_remains_open():
    """
    Preserve support for caller-owned readable text streams.

    :return: None; parsing leaves the borrowed stream open.
    """
    stream = StringIO("2020-05-06T12:00:00Z")
    assert parse(stream) == datetime(2020, 5, 6, 12, tzinfo=UTC)
    assert not stream.closed
