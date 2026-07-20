#!/usr/bin/env python3
"""
CDC 作业 A —— Dataflow(Beam) 把 Datastream 的 MySQL CDC 变更追加写入 Iceberg。

链路: Pub/Sub(GCS 对象通知) → 读对应 Avro → 解析 Datastream 统一 schema
      → Managed.Write(ICEBERG, BigLake REST catalog) → 自动出现在 BigQuery。

写入策略: 追加 CDC changelog 表 rednote_ods.note_interactions_cdc（含 _change_type/_is_deleted/
          _source_ts）；「当前态」由 BQ 视图按 PK 取最新、过滤删除（见 40_bq_usecase）。
          如需真 MERGE，可加周期性 Spark MERGE 压缩（见 README 可选增强）。
"""
import argparse, json, logging, typing

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.gcsio import GcsIO
from apache_beam.transforms import managed


class InteractionCdc(typing.NamedTuple):
    interaction_id: int
    user_id: int
    note_id: int
    action_type: str
    region: str
    device: str
    content_payload: str
    score: int
    created_at: str
    updated_at: str
    _change_type: str
    _is_deleted: bool
    _source_ts_micros: int


beam.coders.registry.register_coder(InteractionCdc, beam.coders.RowCoder)


def _i(v, d=0):
    try:
        return int(v)
    except (TypeError, ValueError):
        return d


def _s(v):
    return "" if v is None else str(v)


def map_record(rec: dict) -> InteractionCdc:
    """Datastream 统一 Avro: 业务列在 payload，元数据在 source_metadata。"""
    p = rec.get("payload") or {}
    meta = rec.get("source_metadata") or {}
    return InteractionCdc(
        interaction_id=_i(p.get("interaction_id")),
        user_id=_i(p.get("user_id")),
        note_id=_i(p.get("note_id")),
        action_type=_s(p.get("action_type")),
        region=_s(p.get("region")),
        device=_s(p.get("device")),
        content_payload=_s(p.get("content_payload")),
        score=_i(p.get("score")),
        created_at=_s(p.get("created_at")),
        updated_at=_s(p.get("updated_at")),
        _change_type=_s(meta.get("change_type") or ("DELETE" if meta.get("is_deleted") else "UPSERT")),
        _is_deleted=bool(meta.get("is_deleted", False)),
        _source_ts_micros=_i(rec.get("source_timestamp")),
    )


class ReadAvroFromNotification(beam.DoFn):
    """输入: (bucket, name)；输出: 展开的 Datastream Avro 记录 dict。"""
    def process(self, element):
        import fastavro
        bucket, name = element
        path = f"gs://{bucket}/{name}"
        try:
            with GcsIO().open(path, "rb") as f:
                for rec in fastavro.reader(f):
                    yield rec
        except Exception as e:  # 单文件失败不拖垮流
            logging.warning("读取 %s 失败: %s", path, e)


def parse_notification(msg) -> typing.Iterable[typing.Tuple[str, str]]:
    attrs = msg.attributes or {}
    if attrs.get("eventType") not in (None, "OBJECT_FINALIZE"):
        return
    try:
        data = json.loads(msg.data.decode("utf-8")) if msg.data else {}
    except Exception:
        data = {}
    bucket = data.get("bucket") or attrs.get("bucketId")
    name = data.get("name") or attrs.get("objectId")
    if not bucket or not name:
        return
    if "/rednote-cdc/" not in f"/{name}" and not name.startswith("mysql-gcs/rednote-cdc/"):
        return
    if not name.endswith(".avro"):
        return
    yield (bucket, name)


def run():
    ap = argparse.ArgumentParser()
    ap.add_argument("--subscription", required=True)
    ap.add_argument("--iceberg_table", default="rednote_ods.note_interactions_cdc")
    ap.add_argument("--catalog_name", default="blms")
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--rest_uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    ap.add_argument("--gcp_project", required=True)
    ap.add_argument("--triggering_seconds", type=int, default=60)
    args, beam_args = ap.parse_known_args()

    opts = PipelineOptions(beam_args, streaming=True, save_main_session=True)

    iceberg_config = {
        "table": args.iceberg_table,
        "catalog_name": args.catalog_name,
        "catalog_properties": {
            "type": "rest",
            "uri": args.rest_uri,
            "warehouse": args.warehouse,
            "header.x-goog-user-project": args.gcp_project,
            "rest.auth.type": "google",
            "io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
            "header.X-Iceberg-Access-Delegation": "vended-credentials",
        },
        "triggering_frequency_seconds": args.triggering_seconds,
    }

    with beam.Pipeline(options=opts) as p:
        (p
         | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=args.subscription, with_attributes=True)
         | "ParseNotify" >> beam.FlatMap(parse_notification)
         | "Reshuffle" >> beam.Reshuffle()
         | "ReadAvro" >> beam.ParDo(ReadAvroFromNotification())
         | "ToRow" >> beam.Map(map_record).with_output_types(InteractionCdc)
         | "WriteIceberg" >> managed.Write(managed.ICEBERG, config=iceberg_config))


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
