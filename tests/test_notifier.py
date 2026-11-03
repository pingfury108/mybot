from __future__ import annotations

from mybot.notifier import esc, html_to_text, split_text


def test_short_text_single_part() -> None:
    assert split_text("hello") == ["hello"]


def test_split_by_paragraph() -> None:
    text = "\n\n".join(["a" * 100, "b" * 100, "c" * 100])
    parts = split_text(text, limit=150)
    assert len(parts) == 3
    assert all(len(p) <= 150 for p in parts)


def test_hard_split_long_block() -> None:
    parts = split_text("x" * 500, limit=100)
    assert len(parts) == 5
    assert "".join(parts) == "x" * 500


def test_esc_and_strip() -> None:
    assert esc("a<b>&c") == "a&lt;b&gt;&amp;c"
    assert html_to_text("<b>hi</b> <i>x</i>") == "hi x"
