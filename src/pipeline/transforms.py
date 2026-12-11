# rodrigo9541 · 2026-05-20
# Diario de bordo: primeira vez levando Beam a serio. A graca e que o MESMO codigo
# roda no DirectRunner aqui no meu note e no Dataflow la na GCP. Separei os
# transforms da pipeline de proposito pra testar tudo sem subir nada na nuvem.
"""Apache Beam transforms for the Pub/Sub -> BigQuery revenue pipeline.

Kept separate from pipeline.py so they run under the DirectRunner in tests - no
Pub/Sub, no BigQuery, no GCP. The exact same transforms run on Dataflow in prod.
"""

from __future__ import annotations

import json

import apache_beam as beam

VALID_CURRENCIES = {"USD", "BRL", "EUR", "MXN"}
FX_TO_USD = {"USD": 1.0, "BRL": 0.19, "EUR": 1.08, "MXN": 0.055}


class ParsePurchase(beam.DoFn):
    """Parse a raw Pub/Sub message into a clean purchase row, dropping junk.

    Anything malformed - bad JSON, missing id, non-purchase, bad amount/currency -
    is silently skipped (emitted to nothing) so one poison message can't stall the
    stream. In prod these would go to a dead-letter topic via a tagged output.
    """

    def process(self, element: bytes | str):
        raw = element.decode("utf-8") if isinstance(element, bytes) else element
        try:
            rec = json.loads(raw)
        except (ValueError, TypeError):
            return
        if not rec.get("event_id") or rec.get("type") != "purchase":
            return
        currency = str(rec.get("currency", "")).upper()
        if currency not in VALID_CURRENCIES:
            return
        try:
            amount = float(rec["amount"])
        except (KeyError, TypeError, ValueError):
            return
        if amount < 0:
            return
        yield {
            "event_id": str(rec["event_id"]),
            "country": str(rec.get("country", "")).upper(),
            "amount_usd": round(amount * FX_TO_USD[currency], 2),
        }


class RevenueByCountry(beam.PTransform):
    """Sum USD revenue per country. (In streaming this runs inside a window.)"""

    def expand(self, pcoll):
        return (
            pcoll
            | "ToKV" >> beam.Map(lambda r: (r["country"], r["amount_usd"]))
            | "Sum" >> beam.CombinePerKey(sum)
            | "ToRow" >> beam.MapTuple(
                lambda country, total: {"country": country, "revenue_usd": round(total, 2)}
            )
        )
