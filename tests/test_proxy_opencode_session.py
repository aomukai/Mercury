"""The OpenCode session header applies only to OpenCode's own hostnames."""

import pytest

from mercury.proxy import needs_opencode_session


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://opencode.ai/inference/go/openai/v1", True),
        ("https://opencode.ai:443/inference/openai/v1", True),
        ("https://api.opencode.ai/v1", True),
        ("https://OPENCODE.AI/v1", True),
        ("https://opencode.ai./v1", True),
        ("https://evilonopencode.ai/v1", False),
        ("https://opencode.ai.evil.example/v1", False),
        ("https://opencode.ai@evil.example/v1", False),
        ("https://not-opencode.ai.example/v1", False),
        ("http://127.0.0.1:8878/v1", False),
        ("", False),
        (None, False),
    ],
)
def test_needs_opencode_session_matches_exact_host_and_subdomains(url, expected):
    assert needs_opencode_session(url) is expected
