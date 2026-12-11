# rodrigo9541 · 2026-05-25
# Diario de bordo: a pipeline de streaming completa. Le do Pub/Sub, janela de 1min
# (com allowed lateness pra evento atrasado), usa os transforms testados e escreve
# no BigQuery. Toda a logica dificil ja foi testada no transforms.py; aqui e so
# ligar os fios. --direct roda local com um arquivo, pra eu brincar sem gastar GCP.
"""Streaming Beam pipeline: Pub/Sub -> 1-min windowed revenue -> BigQuery.

    python -m pipeline.pipeline --project P --subscription S --table P:ds.revenue
    python -m pipeline.pipeline --direct events.jsonl   # local DirectRunner run
"""

from __future__ import annotations

import argparse

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import window

from pipeline.transforms import ParsePurchase, RevenueByCountry

BQ_SCHEMA = "country:STRING,revenue_usd:FLOAT,window_start:TIMESTAMP"


def build(argv: list[str] | None = None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscription")
    parser.add_argument("--table")
    parser.add_argument("--direct", metavar="PATH", help="run locally on a JSONL file")
    args, beam_args = parser.parse_known_args(argv)

    opts = PipelineOptions(beam_args)
    if not args.direct:
        opts.view_as(StandardOptions).streaming = True

    p = beam.Pipeline(options=opts)

    if args.direct:
        messages = p | "ReadFile" >> beam.io.ReadFromText(args.direct)
    else:
        messages = p | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=args.subscription)

    revenue = (
        messages
        | "Parse" >> beam.ParDo(ParsePurchase())
        # Tumbling 1-minute windows; 10-min allowed lateness for stragglers.
        | "Window" >> beam.WindowInto(
            window.FixedWindows(60),
            allowed_lateness=window.Duration(600),
        )
        | "Revenue" >> RevenueByCountry()
    )

    if args.direct:
        revenue | "Print" >> beam.Map(print)
    else:
        revenue | "ToBQ" >> beam.io.WriteToBigQuery(
            args.table,
            schema=BQ_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )
    return p


def main(argv: list[str] | None = None) -> None:
    build(argv).run().wait_until_finish()


if __name__ == "__main__":
    main()
