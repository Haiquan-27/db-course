package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * HBase id-mapping —— 把"用户/餐厅属性"盖到"用户行为"上。
 *
 * 这是用户口径里的那一环：「通过 hbase 进行用户属性和用户行为的 id-mapping
 * （例如用户的 id 和用户的购买事件做关联）」。落在这里的具体形态是：
 *   事件里只有 user_id / restaurant_id（一个字符串），
 *   HBase 里 dim:user / dim:restaurant 以这两个 id 为 rowkey 存着属性，
 *   点查一次盖 5 个字段（user_city / user_gender / user_price_level /
 *   register_channel / restaurant_cuisine），下游 ODS 表里就同时有
 *   "谁" 和 "谁是什么人"。
 *
 * 为什么是同步 Get 而不是 RichAsyncFunction：
 *   单条 Get 是 rowkey 点查，正常 1ms 量级；回放器把整条链路压在每秒几千条，
 *   同步点查撑得住，而异步版要自己管 连接池 + 结果顺序 + 超时，
 *   Flink 1.13 的 async I/O 还要额外的 AsyncWaitOperator，
 *   教学场景下复杂度换来的吞吐收益看不见。真到了点查成为瓶颈那天再换。
 *
 * 缓存：LinkedHashMap（accessOrder=true）+ 上限淘汰。
 *   维表是**静态**的（DimToHBaseJob 一次性灌完，作业运行期不再变），
 *   所以缓存不需要 TTL —— 没有失效问题，只有"装不下"的问题。
 *   100 万用户里活跃的那些会被反复点到，命中率很高；每家餐厅、每个菜品更少。
 *   容量按 20 万条估：一条 5 个短字符串，约 200 字节，20 万条 ~40MB，
 *   TM 给的是 2G 进程内存，放得下。
 *
 * 负缓存：查不到也存（存一个 EMPTY），否则"这个 id 在维表里根本没有"
 *   会变成每条事件都去 HBase 问一次 —— 那正是缓存最该挡住的情况。
 *   user_id 为空（约 15% 的匿名会话）根本不查，直接跳过，不算 miss。
 */
public class DimEnrichmentFunction extends RichMapFunction<TrackEvent, TrackEvent> {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(DimEnrichmentFunction.class);

    private static final byte[] CF = Bytes.toBytes("cf");
    private static final byte[] Q_CITY = Bytes.toBytes("city");
    private static final byte[] Q_GENDER = Bytes.toBytes("gender");
    private static final byte[] Q_PRICE_LEVEL = Bytes.toBytes("price_level");
    private static final byte[] Q_REGISTER_CHANNEL = Bytes.toBytes("register_channel");
    private static final byte[] Q_CUISINE = Bytes.toBytes("cuisine");

    /** 缓存超过这个条目数就淘汰最久未用的。见类注释里的容量估算。 */
    private static final int CACHE_MAX = 200_000;

    /** 负缓存的占位值（与"没查到"区分：LinkedHashMap 允许 null value，但显式占位更好读）。 */
    private static final Map<String, String> ABSENT = java.util.Collections.emptyMap();

    private transient Connection connection;
    private transient Table userTable;
    private transient Table restaurantTable;
    private transient Map<String, Map<String, String>> userCache;
    private transient Map<String, Map<String, String>> restaurantCache;

    private transient org.apache.flink.api.common.accumulators.LongCounter dimLookups;
    private transient org.apache.flink.api.common.accumulators.LongCounter dimHits;
    private transient org.apache.flink.api.common.accumulators.LongCounter dimErrors;
    private transient org.apache.flink.api.common.accumulators.LongCounter dimMissing;

    private String zkQuorum;
    private String znodeParent;
    private String userTableName;
    private String restaurantTableName;

    @Override
    public void open(Configuration cfg) throws Exception {
        // 参数从 main 的 ParameterTool 传进来（env.getConfig().setGlobalJobParameters）。
        // 不硬编码 ZK 地址：同一份 jar 要能对着不同环境跑。
        ParameterTool params = (ParameterTool)
                getRuntimeContext().getExecutionConfig().getGlobalJobParameters();
        zkQuorum = params.get("hbase-zk-quorum", "hbase-master-svc:2181");
        znodeParent = params.get("hbase-znode-parent", "/hbase");
        userTableName = params.get("hbase-user-table", "dim:user");
        restaurantTableName = params.get("hbase-restaurant-table", "dim:restaurant");

        org.apache.hadoop.conf.Configuration hconf = HBaseConfiguration.create();
        hconf.set("hbase.zookeeper.quorum", zkQuorum);
        hconf.set("zookeeper.znode.parent", znodeParent);
        // 只读点查：重试次数压低，免得 HBase 抖动时把整个算子链拖住。
        hconf.setInt("hbase.client.retries.number", 3);
        hconf.setInt("hbase.client.operation.timeout", 5000);

        connection = ConnectionFactory.createConnection(hconf);
        userTable = connection.getTable(TableName.valueOf(userTableName));
        restaurantTable = connection.getTable(TableName.valueOf(restaurantTableName));

        userCache = newLruCache();
        restaurantCache = newLruCache();

        dimLookups = new org.apache.flink.api.common.accumulators.LongCounter();
        dimHits = new org.apache.flink.api.common.accumulators.LongCounter();
        dimErrors = new org.apache.flink.api.common.accumulators.LongCounter();
        dimMissing = new org.apache.flink.api.common.accumulators.LongCounter();
        getRuntimeContext().addAccumulator("dim_lookups", dimLookups);
        getRuntimeContext().addAccumulator("dim_cache_hits", dimHits);
        getRuntimeContext().addAccumulator("dim_errors", dimErrors);
        getRuntimeContext().addAccumulator("dim_missing", dimMissing);

        LOG.info("DimEnrichmentFunction 已连上 HBase zk={} znode={} tables={}/{}",
                zkQuorum, znodeParent, userTableName, restaurantTableName);
    }

    @Override
    public TrackEvent map(TrackEvent event) {
        if (event == null) {
            return null;
        }

        // 匿名会话（约 15%）没有 user_id —— 没有 key 就没什么可查的，直接放过。
        if (event.getUserId() != null && !event.getUserId().isEmpty()) {
            Map<String, String> u = lookup(userCache, userTable, event.getUserId());
            if (u != null) {
                event.setUserCity(u.get("city"));
                event.setUserGender(u.get("gender"));
                event.setUserPriceLevel(parseInt(u.get("price_level")));
                event.setRegisterChannel(u.get("register_channel"));
            }
        }

        if (event.getRestaurantId() != null && !event.getRestaurantId().isEmpty()) {
            Map<String, String> r = lookup(restaurantCache, restaurantTable, event.getRestaurantId());
            if (r != null) {
                event.setRestaurantCuisine(r.get("cuisine"));
            }
        }

        return event;
    }

    /**
     * 查一个 rowkey 的全部属性列。
     *
     * @return 属性表；命中负缓存或查不到时返回 null（调用方据此保持字段为 null）
     */
    private Map<String, String> lookup(Map<String, Map<String, String>> cache,
                                       Table table, String rowKey) {
        Map<String, String> cached = cache.get(rowKey);
        if (cached != null) {
            dimHits.add(1L);
            return cached == ABSENT ? null : cached;
        }

        dimLookups.add(1L);
        Map<String, String> attrs = new LinkedHashMap<>();
        try {
            Result result = table.get(new Get(Bytes.toBytes(rowKey)));
            if (result.isEmpty()) {
                cache.put(rowKey, ABSENT);
                dimMissing.add(1L);
                return null;
            }
            for (byte[] q : new byte[][]{Q_CITY, Q_GENDER, Q_PRICE_LEVEL, Q_REGISTER_CHANNEL}) {
                byte[] v = result.getValue(CF, q);
                if (v != null) {
                    attrs.put(Bytes.toString(q), Bytes.toString(v));
                }
            }
            cache.put(rowKey, attrs);
            return attrs;
        } catch (IOException e) {
            // 单条查不到不能让作业挂：维表富化失败只是"少几个属性列"，
            // 事件本身还是要落 ODS 的。但必须计数 —— 静默吞掉的话，
            // 表现就是"user_city 全是 null"，却没有任何地方说为什么。
            dimErrors.add(1L);
            if (dimErrors.getLocalValue() <= 10) {
                LOG.warn("HBase 点查失败 rowKey={} table={}（后续同类告警不再重复打印）",
                        rowKey, table.getName(), e);
            }
            return null;
        }
    }

    @Override
    public void close() throws Exception {
        if (userTable != null) {
            userTable.close();
        }
        if (restaurantTable != null) {
            restaurantTable.close();
        }
        if (connection != null) {
            connection.close();
        }
    }

    /** 带访问顺序的 LRU：get 会把条目挪到队尾，removeEldestEntry 从队首淘汰。 */
    private static Map<String, Map<String, String>> newLruCache() {
        return new LinkedHashMap<String, Map<String, String>>(1024, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Map<String, String>> eldest) {
                return size() > CACHE_MAX;
            }
        };
    }

    /** HBase 里所有值都是字符串（DimToHBaseJob 统一 cast("string")），这里转回 int。 */
    private static Integer parseInt(String s) {
        if (s == null || s.isEmpty()) {
            return null;
        }
        try {
            return Integer.valueOf(s.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
