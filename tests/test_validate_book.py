from binance_depth.recorder import DepthRecorder


def _r(tmp_path):
    return DepthRecorder(["BTCUSDT"], tmp_path)


def test_valid(tmp_path):
    assert _r(tmp_path)._validate_book([[100.0, 1.0]], [[101.0, 1.0]]) is True


def test_crossed(tmp_path):
    # best_bid >= best_ask
    assert _r(tmp_path)._validate_book([[101.0, 1.0]], [[100.0, 1.0]]) is False


def test_touching_is_crossed(tmp_path):
    # best_bid == best_ask is rejected (>= check)
    assert _r(tmp_path)._validate_book([[100.0, 1.0]], [[100.0, 1.0]]) is False


def test_zero_qty(tmp_path):
    assert _r(tmp_path)._validate_book([[100.0, 0.0]], [[101.0, 1.0]]) is False


def test_negative_qty(tmp_path):
    assert _r(tmp_path)._validate_book([[100.0, -1.0]], [[101.0, 1.0]]) is False


def test_unsorted_bids(tmp_path):
    # bids must be descending
    assert _r(tmp_path)._validate_book(
        [[99.0, 1.0], [100.0, 1.0]], [[101.0, 1.0]]
    ) is False


def test_unsorted_asks(tmp_path):
    # asks must be ascending
    assert _r(tmp_path)._validate_book(
        [[100.0, 1.0]], [[102.0, 1.0], [101.0, 1.0]]
    ) is False


def test_duplicate_bid_price(tmp_path):
    assert _r(tmp_path)._validate_book(
        [[100.0, 1.0], [100.0, 2.0]], [[101.0, 1.0]]
    ) is False


def test_empty_bids(tmp_path):
    assert _r(tmp_path)._validate_book([], [[101.0, 1.0]]) is False


def test_empty_asks(tmp_path):
    assert _r(tmp_path)._validate_book([[100.0, 1.0]], []) is False
