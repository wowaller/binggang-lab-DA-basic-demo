package com.rednote.demo;

import java.util.HashMap;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.extensions.avro.io.AvroIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * CDC 作业 A（Java Beam / Dataflow）：Datastream 的 MySQL CDC 变更 → Iceberg 湖仓，
 * 用 BigQueryMetastoreCatalog，写出的表自动出现在 BigQuery。
 *
 * 链路: Pub/Sub(GCS 对象通知) → 取 .avro 路径 → AvroIO 解析 Datastream 统一 schema
 *       → Row → Managed.write(ICEBERG, catalog-impl=BigQueryMetastoreCatalog)
 * 写入策略: 追加 CDC changelog（含 _change_type/_is_deleted/_source_ts），当前态用 BQ 视图取最新。
 */
public class CdcToIceberg {

  /** Iceberg changelog 表结构（与 MySQL rednote.note_interactions 对齐 + CDC 元数据）。 */
  static final Schema SCHEMA = Schema.builder()
      .addInt64Field("interaction_id")
      .addInt64Field("user_id")
      .addInt64Field("note_id")
      .addStringField("action_type")
      .addStringField("region")
      .addStringField("device")
      .addStringField("content_payload")
      .addInt32Field("score")
      .addStringField("created_at")
      .addStringField("updated_at")
      .addStringField("op_type")          // CDC 变更类型 (UPSERT/DELETE)；避开 BQ 保留前缀 _CHANGE_*
      .addBooleanField("is_deleted")
      .addInt64Field("source_ts")         // source_timestamp (micros)
      .build();

  public interface Options extends PipelineOptions {
    @Description("Pub/Sub subscription (GCS 通知)")
    @Validation.Required String getSubscription();
    void setSubscription(String v);

    @Description("sink 类型: iceberg | bigquery（同一管道，仅换写入 IO）")
    @org.apache.beam.sdk.options.Default.String("iceberg")
    String getSink();
    void setSink(String v);

    // ---- sink=bigquery 用 ----
    @Description("BigQuery 输出表 project.dataset.table")
    String getBqTable();
    void setBqTable(String v);

    // ---- sink=iceberg 用 ----
    @Description("Iceberg 表名 namespace.table")
    String getIcebergTable();
    void setIcebergTable(String v);

    @Description("catalog 名") String getCatalogName();
    void setCatalogName(String v);

    @Description("warehouse gs:// 路径") String getWarehouse();
    void setWarehouse(String v);

    @Description("GCP project") String getGcpProject();
    void setGcpProject(String v);

    @Description("BQ dataset 落地 location") String getGcpLocation();
    void setGcpLocation(String v);

    @Description("触发写入频率(秒)") @org.apache.beam.sdk.options.Default.Integer(60)
    Integer getTriggeringSeconds();
    void setTriggeringSeconds(Integer v);
  }

  /** Pub/Sub GCS 通知 → 命中的 .avro 文件的 gs:// 路径。 */
  static class ParseNotification extends DoFn<PubsubMessage, String> {
    @ProcessElement
    public void process(@Element PubsubMessage msg, OutputReceiver<String> out) {
      Map<String, String> attrs = msg.getAttributeMap();
      if (attrs == null) return;
      String event = attrs.get("eventType");
      if (event != null && !event.equals("OBJECT_FINALIZE")) return;
      String bucket = attrs.get("bucketId");
      String name = attrs.get("objectId");
      if (bucket == null || name == null) return;
      if (!name.startsWith("mysql-gcs/rednote-cdc/") || !name.endsWith(".avro")) return;
      out.output("gs://" + bucket + "/" + name);
    }
  }

  private static String s(GenericRecord r, String f) {
    Object v = r.get(f);
    return v == null ? "" : v.toString();
  }

  private static long l(GenericRecord r, String f) {
    Object v = r.get(f);
    if (v instanceof Number) return ((Number) v).longValue();
    try { return v == null ? 0L : Long.parseLong(v.toString()); } catch (Exception e) { return 0L; }
  }

  private static int i(GenericRecord r, String f) {
    Object v = r.get(f);
    if (v instanceof Number) return ((Number) v).intValue();
    try { return v == null ? 0 : Integer.parseInt(v.toString()); } catch (Exception e) { return 0; }
  }

  /** Datastream 统一 Avro 记录 → Beam Row。业务列在 payload，元数据在 source_metadata。 */
  static Row toRow(GenericRecord rec) {
    GenericRecord p = (GenericRecord) rec.get("payload");
    GenericRecord meta = (GenericRecord) rec.get("source_metadata");
    boolean isDeleted = meta != null && Boolean.TRUE.equals(meta.get("is_deleted"));
    String changeType = meta != null && meta.get("change_type") != null
        ? meta.get("change_type").toString() : (isDeleted ? "DELETE" : "UPSERT");
    long srcTs = rec.get("source_timestamp") instanceof Number
        ? ((Number) rec.get("source_timestamp")).longValue() : 0L;
    return Row.withSchema(SCHEMA)
        .addValue(p == null ? 0L : l(p, "interaction_id"))
        .addValue(p == null ? 0L : l(p, "user_id"))
        .addValue(p == null ? 0L : l(p, "note_id"))
        .addValue(p == null ? "" : s(p, "action_type"))
        .addValue(p == null ? "" : s(p, "region"))
        .addValue(p == null ? "" : s(p, "device"))
        .addValue(p == null ? "" : s(p, "content_payload"))
        .addValue(p == null ? 0 : i(p, "score"))
        .addValue(p == null ? "" : s(p, "created_at"))
        .addValue(p == null ? "" : s(p, "updated_at"))
        .addValue(changeType)
        .addValue(isDeleted)
        .addValue(srcTs)
        .build();
  }

  public static void main(String[] args) {
    Options opts = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    Pipeline p = Pipeline.create(opts);

    // === 共用的读取/解析部分（两个 sink 完全一致）===
    PCollection<Row> rows = p
        .apply("ReadPubSub", PubsubIO.readMessagesWithAttributes().fromSubscription(opts.getSubscription()))
        .apply("ParseNotify", ParDo.of(new ParseNotification()))
        .apply("Reshuffle", Reshuffle.viaRandomKey())
        .apply("ReadAvro", AvroIO.parseAllGenericRecords(CdcToIceberg::toRow).withCoder(RowCoder.of(SCHEMA)));
    rows.setRowSchema(SCHEMA);

    // === 仅 sink 不同：BigQuery IO vs Iceberg（append-only changelog）===
    if ("bigquery".equalsIgnoreCase(opts.getSink())) {
      rows.apply("WriteBigQuery", BigQueryIO.<Row>write()
          .to(opts.getBqTable())
          .useBeamSchema()
          .withMethod(BigQueryIO.Write.Method.STORAGE_API_AT_LEAST_ONCE)
          .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
          .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND));
    } else {
      // BigLake metastore Iceberg REST catalog（iceberg-gcp 1.10 原生）。
      // rest.auth.type=GoogleAuthManager（1.10 才有）；io-impl=GCSFileIO；fs.gs.impl 桥接 gs://。
      Map<String, String> catalogProps = new HashMap<>();
      catalogProps.put("type", "rest");
      catalogProps.put("uri", "https://biglake.googleapis.com/iceberg/v1/restcatalog");
      catalogProps.put("warehouse", opts.getWarehouse());
      catalogProps.put("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");
      catalogProps.put("rest.auth.type", "org.apache.iceberg.gcp.auth.GoogleAuthManager");
      catalogProps.put("header.x-goog-user-project", opts.getGcpProject());
      catalogProps.put("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem");
      catalogProps.put("fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS");
      Map<String, Object> icebergConfig = new HashMap<>();
      icebergConfig.put("table", opts.getIcebergTable());
      icebergConfig.put("catalog_name", opts.getCatalogName());
      icebergConfig.put("catalog_properties", catalogProps);
      icebergConfig.put("triggering_frequency_seconds", opts.getTriggeringSeconds());
      rows.apply("WriteIceberg", Managed.write(Managed.ICEBERG).withConfig(icebergConfig));
    }

    p.run();
  }
}
