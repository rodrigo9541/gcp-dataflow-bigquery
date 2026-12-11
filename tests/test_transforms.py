# rodrigo9541 · 2026-05-22
# Diario de bordo: testando Beam de verdade com o TestPipeline. Jogo umas mensagens
# cruas (uma com JSON quebrado, uma que nao e purchase, uma com moeda invalida) e
# confiro que so as boas passam e que a soma por pais bate. DirectRunner, zero GCP.
import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipeline.transforms import ParsePurchase, RevenueByCountry

MESSAGES = [
    '{"event_id":"e1","type":"purchase","amount":100,"currency":"BRL","country":"br"}',
    '{"event_id":"e2","type":"purchase","amount":50,"currency":"USD","country":"US"}',
    '{"event_id":"e3","type":"purchase","amount":10,"currency":"USD","country":"US"}',
    '{"event_id":"e4","type":"view","amount":0,"currency":"USD","country":"US"}',   # not a purchase
    '{"event_id":"e5","type":"purchase","amount":5,"currency":"XYZ","country":"US"}',  # bad currency
    "this is not json",                                                               # garbage
]


def test_parse_keeps_only_valid_purchases():
    with TestPipeline() as p:
        out = p | beam.Create(MESSAGES) | beam.ParDo(ParsePurchase()) | beam.Map(lambda r: r["event_id"])
        assert_that(out, equal_to(["e1", "e2", "e3"]))


def test_revenue_by_country():
    with TestPipeline() as p:
        rows = (
            p
            | beam.Create(MESSAGES)
            | beam.ParDo(ParsePurchase())
            | RevenueByCountry()
            | beam.Map(lambda r: (r["country"], r["revenue_usd"]))
        )
        # BR: 100 * 0.19 = 19.0 ; US: 50 + 10 = 60.0 (view/bad-currency excluded)
        assert_that(rows, equal_to([("BR", 19.0), ("US", 60.0)]))
