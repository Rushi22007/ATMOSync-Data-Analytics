from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from typing import Any


def money(value: Decimal | int | float | str) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def calculate_opportunity(
    container: dict[str, Any], market_price: dict[str, Any], risk_score: float
) -> dict[str, Decimal | str]:
    """Net spread estimate from explicit contract, market, exposure, and logistics inputs."""
    quantity = Decimal(str(container["quantity_kg"]))
    contract = Decimal(str(container["contract_price_per_kg"]))
    market = Decimal(str(market_price["price_per_kg"]))
    risk_fraction = Decimal(str(risk_score)) / Decimal("100")
    cost = Decimal(str(container["logistics_cost"]))
    gross_spread = (market - contract) * quantity
    exposed_value = contract * quantity
    expected_loss = exposed_value * risk_fraction
    net = gross_spread - expected_loss - cost
    return {
        "gross_market_spread": money(gross_spread),
        "expected_spoilage_loss": money(expected_loss),
        "logistics_cost": money(cost),
        "net_opportunity": money(net),
        "currency": str(container["currency"]),
    }
