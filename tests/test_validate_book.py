"""Book-invariant tests for the module-level public validate_book."""
from binance_depth import validate_book


def test_valid():
    assert validate_book([[100.0, 1.0]], [[101.0, 1.0]]) is True


def test_valid_multi_level():
    assert validate_book(
        [[100.0, 1.0], [99.0, 2.0]], [[101.0, 1.0], [102.0, 2.0]]
    ) is True


def test_crossed():
    # best_bid >= best_ask
    assert validate_book([[101.0, 1.0]], [[100.0, 1.0]]) is False


def test_touching_is_crossed():
    # best_bid == best_ask is rejected (>= check)
    assert validate_book([[100.0, 1.0]], [[100.0, 1.0]]) is False


def test_zero_qty():
    assert validate_book([[100.0, 0.0]], [[101.0, 1.0]]) is False


def test_negative_qty():
    assert validate_book([[100.0, -1.0]], [[101.0, 1.0]]) is False


def test_unsorted_bids():
    # bids must be descending
    assert validate_book(
        [[99.0, 1.0], [100.0, 1.0]], [[101.0, 1.0]]
    ) is False


def test_unsorted_asks():
    # asks must be ascending
    assert validate_book(
        [[100.0, 1.0]], [[102.0, 1.0], [101.0, 1.0]]
    ) is False


def test_duplicate_bid_price():
    assert validate_book(
        [[100.0, 1.0], [100.0, 2.0]], [[101.0, 1.0]]
    ) is False


def test_empty_bids():
    assert validate_book([], [[101.0, 1.0]]) is False


def test_empty_asks():
    assert validate_book([[100.0, 1.0]], []) is False
