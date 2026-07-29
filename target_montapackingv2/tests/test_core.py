"""Tests for Montapacking target behavior."""

import logging

import pytest  # type: ignore[import-not-found]

from target_montapackingv2 import sinks


class FakeResponse:
    def json(self):
        return {"UniqueId": "buy-order-id"}


class FakeSink(sinks.InboundForecastSink):
    endpoint = "inboundforecast/group"

    def __init__(self, config, error_message):
        self._config = config
        self.error_message = error_message
        self.requests = []

    @property
    def config(self):
        return self._config

    @property
    def logger(self):
        return logging.getLogger(__name__)

    def request_api(self, method, endpoint, request_data):
        self.requests.append(request_data)
        if len(self.requests) == 1:
            raise sinks.InvalidPayloadError(self.error_message)
        return FakeResponse()


INVALID_PRODUCTS_ERROR = (
    '{"InvalidReasons": ['
    '{"Code": 1, "Message": "Invalid reasons for SKU: 1002818 '
    '[2; No products found for provided sku]"}, '
    '{"Code": 1, "Message": "Invalid reasons for SKU: deleted-2 '
    '[2; No products found for provided sku]"}'
    "]}"
)


def buy_order_record():
    return {
        "Reference": "order-1",
        "InboundForecasts": [
            {"Sku": "1002818", "Quantity": 1},
            {"Sku": "valid", "Quantity": 2},
            {"Sku": "deleted-2", "Quantity": 3},
        ],
    }


def test_invalid_products_are_removed_and_buy_order_is_retried():
    sink = FakeSink(
        {"export_remove_invalid_products": True}, INVALID_PRODUCTS_ERROR
    )
    record = buy_order_record()

    result = sinks.InboundForecastSink.upsert_record(sink, record, {})

    assert result[0] == "buy-order-id"
    assert sink.requests[1]["InboundForecasts"] == [
        {"Sku": "valid", "Quantity": 2}
    ]


@pytest.mark.parametrize(
    "config",
    [{}, {"export_remove_invalid_products": False}],
)
def test_invalid_product_error_is_unchanged_when_flag_is_disabled(config):
    sink = FakeSink(config, INVALID_PRODUCTS_ERROR)

    with pytest.raises(sinks.InvalidPayloadError):
        sinks.InboundForecastSink.upsert_record(sink, buy_order_record(), {})

    assert len(sink.requests) == 1


def test_buy_order_is_not_retried_when_all_lines_are_invalid():
    sink = FakeSink(
        {"export_remove_invalid_products": True}, INVALID_PRODUCTS_ERROR
    )
    record = {
        "Reference": "order-1",
        "InboundForecasts": [{"Sku": "1002818", "Quantity": 1}],
    }

    with pytest.raises(sinks.InvalidPayloadError):
        sinks.InboundForecastSink.upsert_record(sink, record, {})

    assert len(sink.requests) == 1
