"""Validate literal credential references shared by settings and source owners.

This helper performs no environment lookup, plugin loading or file access.
"""

from typing import Any
from urllib.parse import parse_qsl, urlsplit


def validate_secret_references(options: dict[str, Any]) -> None:
    """Reject structured credentials and credential-bearing URLs without echoing them."""
    for key, value in options.items():
        if not isinstance(key, str):
            raise ValueError("Provider option names must be strings.")
        lowered = key.lower()
        secret = any(
            word in lowered
            for word in (
                "password",
                "secret",
                "api_key",
                "authorization",
                "access_token",
                "credential",
                "cookie",
                "token",
            )
        )
        if secret and not key.endswith("_env"):
            raise ValueError(
                "Managed provider credentials must use environment references."
            )
        if key.endswith("_env"):
            if (
                not isinstance(value, str)
                or not value
                or not value.replace("_", "a").isalnum()
                or value[0].isdigit()
            ):
                raise ValueError(
                    "Credential reference must name an environment variable."
                )
        elif isinstance(value, dict):
            validate_secret_references(value)
        elif isinstance(value, list):
            for item in value:
                validate_secret_references({"item": item})
        elif isinstance(value, str):
            # Match the URL parser used by consumers, including normalized
            # scheme casing and leading control/whitespace characters.
            parsed = urlsplit(value)
            if not parsed.netloc and parsed.scheme not in ("http", "https"):
                continue
            search_template = (
                key == "search_url"
                and value.count("{searchTerms}") == 1
                and all(
                    v == "{searchTerms}"
                    for _, v in parse_qsl(parsed.query, keep_blank_values=True)
                )
            )
            if (
                parsed.username is not None
                or parsed.password is not None
                or parsed.query
                and not search_template
                or parsed.fragment
            ):
                raise ValueError(
                    "Configured source URLs cannot contain credentials or queries."
                )
