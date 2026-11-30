package com.db.course.flink;

import org.apache.avro.reflect.Nullable;

/**
 * ods.track_stream 的行类型 —— Flink Parquet bulk sink 的落盘形状。
 *
 * 为什么是"公开字段、没有 getter/setter"的光板类，而不是 Lombok @Data：
 *   Parquet 的列名来自 Avro schema，而 Avro 的 {@code ReflectData} 生成 schema 时，
 *   对**公开字段**直接用字段名（event_id 就是 event_id），对**bean 属性**却用
 *   推导出来的属性名（getEventId → eventId）。一旦有 getter，列名就变成 eventId，
 *   Hive 里声明的是 event_id —— 大小写不同的两个名字，查询直接报列不存在，
 *   而且报错发生在很久以后的查询阶段，不是写入阶段。
 *   所以这里刻意只有公开字段：列名 = 字段名 = Hive 列名，三者严格一致。
 *   加 getter/setter 会静默改掉列名，别加。
 *
 * 字段顺序与 config/hive-ddl.sql 的 ods.track_stream 列顺序一致（29 列），
 * 便于逐列对照。顺序本身不影响正确性（Parquet 按列名读），但改 DDL 列时
 * 看一眼这里能省一次对数。
 *
 * 每个字段都标 {@code @Nullable}：Avro 1.9+ 的 ReflectData 对未标注的字段
 * 默认当作**非空**，而实际数据里这些列大量为空（匿名会话没有 user_id、
 * 一半事件没有 referrer…）。漏标一个，写第一条 null 就会 NPE 崩在 TM 上。
 */
public class TrackEventRow {

    @Nullable public String event_id;
    @Nullable public String event_name;
    /**
     * UTC 时间字符串，形如 2025-11-26T12:34:42.000。
     *
     * 写字符串不写 timestamp，是**故意的**：Parquet 里 Avro 的 timestamp 需要
     * logical type，而 Flink 落盘时并不经过 Hive 的类型系统；写成字符串后
     * Spark 读出来的 schema 就是 string，和 config/hive-ddl.sql 里
     * ods.track_stream.event_time 声明的 STRING 一致。若这里写 timestamp、
     * DDL 声明 TIMESTAMP，Spark 一旦按文件 schema 推断就会把 metastore 里
     * 的类型顶掉，两边开始各说各话 —— DWD 层做一次显式 cast 才是干净的做法。
     */
    @Nullable public String event_time;
    @Nullable public String user_id;
    @Nullable public String device_id;
    @Nullable public String session_id;
    @Nullable public String page_name;
    @Nullable public String page_url;
    @Nullable public String element_id;
    @Nullable public String restaurant_id;
    @Nullable public String item_id;
    @Nullable public Integer duration_ms;
    @Nullable public String referrer;
    @Nullable public String utm_source;
    @Nullable public String utm_medium;
    @Nullable public String utm_campaign;
    @Nullable public String city;
    @Nullable public String province;
    @Nullable public String district;
    @Nullable public String device_type;
    @Nullable public String os_type;
    @Nullable public String app_version;
    @Nullable public String properties;

    // ---- HBase id-mapping 富化列（DimEnrichmentFunction 盖章）----
    @Nullable public String user_city;
    @Nullable public String user_gender;
    @Nullable public Integer user_price_level;
    @Nullable public String register_channel;
    @Nullable public String restaurant_cuisine;

    // ---- 身份归一（DimEnrichmentFunction 按 device_id 查 dim:id_map 盖章）----
    /**
     * 事件本身没有 user_id 时补出来的用户。
     *
     * **追加在最后一列**，而不是插到 user_id 旁边：ods.track_stream 是已经存在的
     * Parquet 外表，新增列只能往后加（见 hive-ddl.sql 里的注释）；这一列的位置
     * 必须与那边一致。
     */
    @Nullable public String user_id_mapped;
}
