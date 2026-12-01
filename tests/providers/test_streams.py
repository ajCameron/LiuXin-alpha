"""Exercise optional acquisition, hostile adapters and consumer lifetime."""

import io
from contextlib import contextmanager

import pytest

from LiuXin_alpha.providers.api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ProviderAssetRef,
    ProviderAssetStream,
    ProviderCapabilities,
    ProviderContractError,
    ProviderDescription,
    ProviderRecordRef,
    ProviderUnavailable,
    ProviderUnsupported,
)
from LiuXin_alpha.providers.registry import ProviderRegistry


class Source(BaseProvider):
    description = ProviderDescription(
        "test", "test", "Test", ProviderCapabilities(open_asset=True)
    )

    def __init__(self, data=b"abcdef", size=6):
        self.stream = io.BytesIO(data)
        self.asset = ExternalAssetDescriptor(
            ProviderAssetRef("test", "a"),
            ProviderRecordRef("test", "ebook", "1"),
            size_bytes=size,
        )
        self.closed = False

    @contextmanager
    def open_asset(self, ref):
        try:
            yield ProviderAssetStream(self.asset, self.stream)
        finally:
            self.closed = True
            self.stream.close()


def test_metadata_only_provider_remains_valid():
    class MetadataOnly(BaseProvider):
        description = ProviderDescription("test", "test", "Test")

    with pytest.raises(ProviderUnsupported):
        with ProviderRegistry([MetadataOnly()]).open_asset(
            ProviderAssetRef("test", "a")
        ):
            pytest.fail("Unsupported provider opened")


@pytest.mark.parametrize("early", [False, True])
def test_stream_is_bounded_and_always_closed(early):
    source = Source()
    with ProviderRegistry([source]).open_asset(source.asset.ref) as opened:
        assert opened.reader.read(2) == b"ab"
        if not early:
            assert opened.reader.read(20) == b"cdef"
            assert opened.reader.read(20) == b""
    assert source.closed
    with pytest.raises(ValueError, match="closed"):
        opened.reader.read(1)


def test_consumer_exception_is_preserved_and_closes_source():
    source = Source()
    with pytest.raises(LookupError, match="consumer"):
        with ProviderRegistry([source]).open_asset(source.asset.ref):
            raise LookupError("consumer")
    assert source.closed


@pytest.mark.parametrize("size", [0, -1, True, 1.5, "2"])
def test_invalid_read_size_never_reaches_source(size):
    source = Source()
    with ProviderRegistry([source]).open_asset(source.asset.ref) as opened:
        with pytest.raises(ValueError):
            opened.reader.read(size)
        assert source.stream.tell() == 0


@pytest.mark.parametrize("data,size", [(b"short", 8), (b"longer", 2)])
def test_truncated_or_oversized_source_is_not_success(data, size):
    source = Source(data, size)
    with pytest.raises(ProviderUnavailable, match="length"):
        with ProviderRegistry([source]).open_asset(source.asset.ref) as opened:
            while opened.reader.read(2):
                pass
    assert source.closed


def test_unknown_size_can_be_consumed():
    source = Source(size=None)
    with ProviderRegistry([source]).open_asset(source.asset.ref) as opened:
        assert opened.reader.read(20) == b"abcdef"
        assert opened.reader.read(20) == b""


@pytest.mark.parametrize("response", ["text", None, b"too many bytes"])
def test_bad_chunks_are_contract_errors(response):
    source = Source(size=None)
    source.stream.read = lambda size: response
    with pytest.raises(ProviderContractError):
        with ProviderRegistry([source]).open_asset(source.asset.ref) as opened:
            opened.reader.read(1)
    assert source.closed


def test_wrong_identity_is_closed_before_exposure():
    source = Source()
    with pytest.raises(ProviderContractError):
        with ProviderRegistry([source]).open_asset(
            ProviderAssetRef("test", "different")
        ):
            pytest.fail("Mismatched stream exposed")
    assert source.closed


def test_adapter_read_errors_do_not_expose_secret_text():
    source = Source()

    def fail(size):
        raise OSError("password=private")

    source.stream.read = fail
    with pytest.raises(
        ProviderUnavailable, match="^Provider operation failed.$"
    ) as error:
        with ProviderRegistry([source]).open_asset(source.asset.ref) as opened:
            opened.reader.read(1)
    assert "private" in str(error.value.__cause__)
    assert source.closed


def test_claimed_capability_requires_implementation():
    class FalseClaim(BaseProvider):
        description = Source.description

    with pytest.raises(ValueError, match="open_asset"):
        ProviderRegistry([FalseClaim()])


def test_open_and_cleanup_errors_are_sanitized():
    class FailsOpening(Source):
        @contextmanager
        def open_asset(self, ref):
            raise OSError("private-token")
            yield

    class FailsClosing(Source):
        @contextmanager
        def open_asset(self, ref):
            try:
                yield ProviderAssetStream(self.asset, self.stream)
            finally:
                self.stream.close()
                raise OSError("private-token")

    for source in (FailsOpening(), FailsClosing()):
        with pytest.raises(ProviderUnavailable, match="^Provider operation failed.$"):
            with ProviderRegistry([source]).open_asset(source.asset.ref):
                pass
