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
 * HBase id-mapping —— 两件事：**先归一身份，再盖属性**。
 *
 * 这是用户口径里的那一环：「通过 hbase 进行用户属性和用户行为的 id-mapping
 * （例如用户的 id 和用户的购买事件做关联）」。落在这里的具体形态是三步：
 *
 *   1) 身份归一：事件没有 user_id（数据集中约 15% 的匿名会话）而 device_id 非空时，
 *      按 device_id 点查 dim:id_map，把结果盖到 user_id_mapped —— **不覆盖 user_id**，
 *      匿名与否要留在数据里可审计。
 *   2) 用**有效 id**（user_id，或补出来的 user_id_mapped）点查 dim:user，盖 4 个用户属性。
 *   3) 不管事件是谁，按 restaurant_id 点查 dim:restaurant，盖菜系。
 *   下游 ODS 表里就同时有"谁"（或"这台设备是谁"）和"谁是什么人"。
 *
 * dim:id_map 是批腿 IdMapBuildJob 从 ods.events ∪ ods.orders 算出来的设备 → 用户
 * 映射（每台设备取窗口内最近一次带 user_id 的会话）。所以实时腿只能补回"批腿已经
 * 见过"的设备，覆盖率 = 上一次 id-map 跑过的窗口 —— 这是批维表的简化，不是纯流式 mapping。
 *
 * 为什么是同步 Get 而不是 RichAsyncFunction：
 *   单条 Get 是 rowkey 点查，正常 1ms 量级；回放器把整条链路压在每秒几千条，
 *   同步点查撑得住，而异步版要自己管 连接池 + 结果顺序 + 超时，
 *   Flink 1.13 的 async I/O 还要额外的 AsyncWaitOperator，
 *   当前吞吐下复杂度换来的收益看不见。真到了点查成为瓶颈那天再换。
 *
 * 缓存：LinkedHashMap（accessOrder=true）+ 上限淘汰。
 *   维表是**静态**的（DimToHBaseJob 一次性灌完，作业运行期不再变），
 *   所以缓存不需要 TTL —— 没有失效问题，只有"装不下"的问题。
 *   100 万用户里活跃的那些会被反复点到，命中率很高；每家餐厅、每个菜品更少。
 *   容量按 20 万条估：一条 5 个短字符串，约 200 字节，20 万条 ~40MB，
 *   TM 给的是 2G 进程内存，放得下。
 *
 * 负缓存：查不到也存（存一个 EMPTY / ID_MAP_ABSENT），否则"这个 id 在维表里根本没有"
 *   会变成每条事件都去 HBase 问一次 —— 那正是缓存最该挡住的情况。
 *   匿名会话先查 dim:id_map（按设备），补不回来才放过 —— 补不回来的设备同样进负缓存。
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
    /** dim:id_map 的列：device_id → user_id（rowkey 是 device_id） */
    private static final byte[] Q_ID_MAP_USER = Bytes.toBytes("user_id");

    /** id_map 负缓存的占位值：device_id 在映射表里查不到（或补出来的 user_id 是空串）。 */
    private static final String ID_MAP_ABSENT = "\u0000ABSENT";

    /** 缓存超过这个条目数就淘汰最久未用的。见类注释里的容量估算。 */
    private static final int CACHE_MAX = 200_000;

    /** 负缓存的占位值（与"没查到"区分：LinkedHashMap 允许 null value，但显式占位更好读）。 */
    private static final Map<String, String> ABSENT = java.util.Collections.emptyMap();

    private transient Connection connection;
    private transient Table userTable;
    private transient Table restaurantTable;
    private transient Table idMapTable;
    private transient Map<String, Map<String, String>> userCache;
    private transient Map<String, Map<String, String>> restaurantCache;
    private transient Map<String, String> idMapCache;

    private transient org.apache.flink.api.common.accumulators.LongCounter dimLookups;
    private transient org.apache.flink.api.common.accumulators.LongCounter dimHits;
    private transient org.apache.flink.api.common.accumulators.LongCounter dimErrors;
    private transient org.apache.flink.api.common.accumulators.LongCounter dimMissing;
    private transient org.apache.flink.api.common.accumulators.LongCounter idMapLookups;
    private transient org.apache.flink.api.common.accumulators.LongCounter idMapHits;
    private transient org.apache.flink.api.common.accumulators.LongCounter idMapErrors;
    /** 被补回身份的事件数 —— 这个数应该明显大于 0，否则 dim:id_map 是空的。 */
    private transient org.apache.flink.api.common.accumulators.LongCounter identityMapped;

    private String zkQuorum;
    private String znodeParent;
    private String userTableName;
    private String restaurantTableName;
    private String idMapTableName;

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
        idMapTableName = params.get("hbase-id-map-table", "dim:id_map");

        org.apache.hadoop.conf.Configuration hconf = HBaseConfiguration.create();
        hconf.set("hbase.zookeeper.quorum", zkQuorum);
        hconf.set("zookeeper.znode.parent", znodeParent);
        // 本模块的 shade 插件把 org.apache.hadoop.* 重定位到 shaded.org.apache.hadoop.*
        // （见 pom 的 relocation）。HBase 的 UserProvider 在**静态块**里按字符串配置
        // 反射加载 hadoop.security.group.mapping，字符串不会被重定位改写，于是拿到
        // Flink 镜像里 unshaded 的 hadoop-common 类 —— 它不实现 shaded 的
        // GroupMappingServiceProvider，启动即 ExceptionInInitializerError。
        // 真正生效的修复在本模块的 src/main/resources/core-site.xml 与 hbase-site.xml
        // （SecurityUtil/UserProvider 用的都是它们自己新建的 Configuration，
        // 调用方的 hconf.set 它们看不见）；这里保留同一份键值只为让"连接用的配置"自身也自洽。
        hconf.set("hadoop.security.group.mapping",
                "shaded.org.apache.hadoop.security.ShellBasedUnixGroupsMapping");
        // 同一个病的第二处：cell block codec 类名会随 RPC 连接头发到服务端，服务端按
        // 字符串加载 —— 拿到的是 shaded 前缀的类名，unshaded 服务端直接
        // UnsupportedCellCodecException 并关连接（每条 Get 都失败/挂住）。
        // 两个键都置空 = 关掉 cell block 编码，cell 逐条走 protobuf。
        // 生效的副本在 hbase-site.xml；这里同样设置，因为 RpcClient 读的是调用方传入的 conf。
        hconf.set("hbase.client.rpc.codec", "");
        hconf.set("hbase.client.default.rpc.codec", "");
        // 只读点查：重试次数压低，免得 HBase 抖动时把整个算子链拖住。
        hconf.setInt("hbase.client.retries.number", 3);
        hconf.setInt("hbase.client.operation.timeout", 5000);

        connection = ConnectionFactory.createConnection(hconf);
        userTable = connection.getTable(TableName.valueOf(userTableName));
        restaurantTable = connection.getTable(TableName.valueOf(restaurantTableName));
        idMapTable = connection.getTable(TableName.valueOf(idMapTableName));

        userCache = newLruCache();
        restaurantCache = newLruCache();
        idMapCache = newStringLruCache();

        dimLookups = new org.apache.flink.api.common.accumulators.LongCounter();
        dimHits = new org.apache.flink.api.common.accumulators.LongCounter();
        dimErrors = new org.apache.flink.api.common.accumulators.LongCounter();
        dimMissing = new org.apache.flink.api.common.accumulators.LongCounter();
        idMapLookups = new org.apache.flink.api.common.accumulators.LongCounter();
        idMapHits = new org.apache.flink.api.common.accumulators.LongCounter();
        idMapErrors = new org.apache.flink.api.common.accumulators.LongCounter();
        identityMapped = new org.apache.flink.api.common.accumulators.LongCounter();
        getRuntimeContext().addAccumulator("dim_lookups", dimLookups);
        getRuntimeContext().addAccumulator("dim_cache_hits", dimHits);
        getRuntimeContext().addAccumulator("dim_errors", dimErrors);
        getRuntimeContext().addAccumulator("dim_missing", dimMissing);
        getRuntimeContext().addAccumulator("id_map_lookups", idMapLookups);
        getRuntimeContext().addAccumulator("id_map_cache_hits", idMapHits);
        getRuntimeContext().addAccumulator("id_map_errors", idMapErrors);
        getRuntimeContext().addAccumulator("identity_mapped", identityMapped);

        LOG.info("DimEnrichmentFunction 已连上 HBase zk={} znode={} tables={}/{}/{}",
                zkQuorum, znodeParent, userTableName, restaurantTableName, idMapTableName);
    }

    @Override
    public TrackEvent map(TrackEvent event) {
        if (event == null) {
            return null;
        }

        // ---- 1) 身份归一：没有 user_id 时按 device_id 查 dim:id_map ----
        // 不覆盖 user_id：匿名与否要留在数据里（DWD 用它算 is_anonymous 并可审计）。
        String effectiveUserId = event.getUserId();
        if (effectiveUserId == null || effectiveUserId.isEmpty()) {
            String mapped = lookupDeviceUser(event.getDeviceId());
            if (mapped != null) {
                event.setUserIdMapped(mapped);
                effectiveUserId = mapped;
                identityMapped.add(1L);
            }
        }

        // ---- 2) 用有效 id 盖用户属性（直接登录的和补回来的走同一次点查）----
        if (effectiveUserId != null && !effectiveUserId.isEmpty()) {
            Map<String, String> u = lookup(userCache, userTable, effectiveUserId);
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

    /**
     * 按 device_id 查 dim:id_map，返回补出来的 user_id。
     *
     * 与 lookup() 共用同一套缓存思路（LRU + 负缓存），但结果只有一个字符串，
     * 所以单独一个缓存：把它塞进 userCache（Map<String, Map<...>>）只会让读的人多绕一层。
     */
    private String lookupDeviceUser(String deviceId) {
        if (deviceId == null || deviceId.isEmpty()) {
            return null;
        }
        if (idMapCache.containsKey(deviceId)) {
            idMapHits.add(1L);
            String cached = idMapCache.get(deviceId);
            return ID_MAP_ABSENT.equals(cached) ? null : cached;
        }

        idMapLookups.add(1L);
        try {
            Result result = idMapTable.get(new Get(Bytes.toBytes(deviceId)));
            byte[] v = result.getValue(CF, Q_ID_MAP_USER);
            String uid = v == null ? null : Bytes.toString(v).trim();
            if (uid == null || uid.isEmpty()) {
                idMapCache.put(deviceId, ID_MAP_ABSENT);
                return null;
            }
            idMapCache.put(deviceId, uid);
            return uid;
        } catch (IOException e) {
            // 与维表点查同样的原则：单条失败不挂作业，但必须计数。
            // 静默吞掉的表现是"匿名比例没下降"，却没有任何地方说为什么。
            idMapErrors.add(1L);
            if (idMapErrors.getLocalValue() <= 10) {
                LOG.warn("dim:id_map 点查失败 deviceId={}（后续同类告警不再重复打印）", deviceId, e);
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
        if (idMapTable != null) {
            idMapTable.close();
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

    /** id_map 缓存：值只有一个字符串（user_id），负缓存用 ID_MAP_ABSENT 占位。 */
    private static Map<String, String> newStringLruCache() {
        return new LinkedHashMap<String, String>(1024, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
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
