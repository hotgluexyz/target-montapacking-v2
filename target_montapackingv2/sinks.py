"""Montapackingv2 target sink class, which handles writing streams."""

import re

from hotglue_etl_exceptions import InvalidPayloadError  # type: ignore[import-not-found]

from target_montapackingv2.client import MontapackingSink


class InboundForecastSink(MontapackingSink):

    endpoint = "inboundforecast/group"
    name = "BuyOrders"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        line_items = self.parse_json(record.get("line_items", []))
        delivery_date = self.convert_datetime(record.get("created_at"))  # type: ignore[arg-type]
        transaction_date = self.convert_datetime(record.get("transaction_date"))  # type: ignore[arg-type]

        lines = [
            {
                "DeliveryDate": delivery_date,
                "Sku": i.get("sku"),
                "Quantity": i.get("quantity"),
                "Batch": i.get("batch")
            }
            for i in line_items
        ]

        mapping = {
            "Reference": str(record.get("id")),
            "SupplierCode": record.get("customer_id"),
            "InboundForecasts": lines,
            "Created": transaction_date,  # seems like Montapacking API ignores this field
            "DeliveryDate": delivery_date,
        }

        return mapping

    def upsert_record(self, record: dict, context: dict):
        try:
            buy_order_response = self.request_api(
                "POST", endpoint=self.endpoint, request_data=record
            )
        except InvalidPayloadError as error:
            if not self.config.get("export_remove_invalid_products"):
                raise

            invalid_skus = set(
                re.findall(
                    r"Invalid reasons for SKU:\s*(\S+)\s+"
                    r"\[\d+\s*;\s*No products found for provided sku\]",
                    str(error),
                    re.IGNORECASE,
                )
            )
            lines = record["InboundForecasts"]
            valid_lines = [line for line in lines if str(line["Sku"]) not in invalid_skus]
            if len(valid_lines) in (0, len(lines)):
                raise

            self.logger.warning(
                "Retrying BuyOrder without invalid SKU(s): %s",
                ", ".join(sorted(invalid_skus)),
            )
            retry_record = {**record, "InboundForecasts": valid_lines}
            buy_order_response = self.request_api(
                "POST", endpoint=self.endpoint, request_data=retry_record
            )

        buy_order_remoteId = buy_order_response.json()["UniqueId"]
        # input_id = record.get("id")
        self.logger.info(f"BuyOrder created succesfully with UniqueId {buy_order_remoteId}")

        return buy_order_remoteId, True, {}


class UpdateInventory(MontapackingSink):

    name = "UpdateInventory"
    endpoint = "UpdateInventory"

    def preprocess_record(self, record: dict, context: dict) -> None:
        pass

    def upsert_record(self, record: dict, context: dict) -> None:
        pass
