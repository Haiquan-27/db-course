package com.db.course.crowd.service.mongo;

import com.db.course.common.annotation.StorageBackend;
import com.db.course.common.exception.StorageBackendException;
import com.db.course.crowd.model.AdCreative;
import com.db.course.crowd.service.AdCreativeReadService;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Sorts;
import lombok.extern.slf4j.Slf4j;
import org.bson.Document;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * MongoDB-backed implementation of {@link AdCreativeReadService}.
 * <p>
 * Uses the MongoDB Java Sync Driver (4.x) to read ad creative documents.
 * MongoDB's document model stores the entire creative (with nested Content,
 * Targeting, Stats) as a single BSON document -- one query retrieves everything
 * without JOINs. This is the key advantage over MySQL JSON columns for
 * document-oriented data.
 * <p>
 * Activated by {@code @Profile("mongo")}.
 */
@Slf4j
@Service("ad-mongo")
@StorageBackend("mongo")
public class AdCreativeReadServiceMongoImpl implements AdCreativeReadService {

    private final MongoCollection<Document> adCreativeCollection;

    public AdCreativeReadServiceMongoImpl(MongoClient mongoClient,
                                          @Value("${mongodb.database:db_course_crowd}") String dbName,
                                          @Value("${mongodb.collection-ad-creatives:ad_creatives}") String collectionName) {
        MongoDatabase database = mongoClient.getDatabase(dbName);
        this.adCreativeCollection = database.getCollection(collectionName);
    }

    /** Read a BSON numeric field as Long, tolerating Integer/Long/Number storage. */
    private static Long readLong(Document doc, String key) {
        Object v = doc.get(key);
        return v instanceof Number ? ((Number) v).longValue() : null;
    }

    /** Read a BSON numeric field as Double, tolerating Integer/Long/Double/Number storage. */
    private static Double readDouble(Document doc, String key) {
        Object v = doc.get(key);
        return v instanceof Number ? ((Number) v).doubleValue() : null;
    }

    @Override
    public AdCreative getCreative(String adId) {
        checkCollectionAvailable();
        try {
            Document doc = adCreativeCollection.find(Filters.eq("ad_id", adId)).first();

            if (doc == null) {
                log.warn("MongoDB: ad creative not found for adId={}", adId);
                return null;
            }

            return documentToAdCreative(doc);
        } catch (Exception e) {
            log.error("MongoDB getCreative failed for adId={}: {}", adId, e.getMessage(), e);
            throw new StorageBackendException(
                    "mongo", "MongoDB query failed: " + e.getMessage(), e);
        }
    }

    @Override
    public List<AdCreative> listByAdvertiser(String advertiserId, int page, int size) {
        checkCollectionAvailable();
        if (page < 1) {
            page = 1;
        }
        if (size < 1 || size > 1000) {
            size = 20;
        }

        int skip = (page - 1) * size;

        try {
            List<Document> docs = adCreativeCollection
                    .find(Filters.eq("advertiser_id", advertiserId))
                    .sort(Sorts.descending("create_time"))
                    .skip(skip)
                    .limit(size)
                    .into(new ArrayList<>());

            log.info("MongoDB listByAdvertiser: advertiserId={}, page={}, size={}, found={}",
                    advertiserId, page, size, docs.size());

            return docs.stream()
                    .map(this::documentToAdCreative)
                    .collect(Collectors.toList());
        } catch (Exception e) {
            log.error("MongoDB listByAdvertiser failed for advertiserId={}: {}", advertiserId, e.getMessage(), e);
            throw new StorageBackendException(
                    "mongo", "MongoDB query failed: " + e.getMessage(), e);
        }
    }

    @Override
    public List<AdCreative> findActiveByContext(String city, String mealTime) {
        checkCollectionAvailable();
        // 嵌套字段查询:targeting.cities / targeting.meal_times。Mongo 的文档模型优势所在 ——
        // 一次 find 直接查嵌套数组,无需 JSON_EXTRACT。null 维度不过滤。
        List<org.bson.conversions.Bson> conds = new ArrayList<>();
        conds.add(Filters.eq("status", "active"));
        if (city != null && !city.isEmpty()) {
            conds.add(Filters.in("targeting.cities", city));
        }
        if (mealTime != null && !mealTime.isEmpty()) {
            conds.add(Filters.in("targeting.meal_times", mealTime));
        }
        try {
            List<Document> docs = adCreativeCollection
                    .find(Filters.and(conds.toArray(new org.bson.conversions.Bson[0])))
                    .sort(Sorts.descending("targeting.bid_price"))
                    .limit(50)
                    .into(new ArrayList<>());
            log.info("MongoDB findActiveByContext: city={}, mealTime={}, found={}", city, mealTime, docs.size());
            return docs.stream().map(this::documentToAdCreative).collect(Collectors.toList());
        } catch (Exception e) {
            log.error("MongoDB findActiveByContext failed: {}", e.getMessage(), e);
            throw new StorageBackendException("mongo", "MongoDB query failed: " + e.getMessage(), e);
        }
    }

    private void checkCollectionAvailable() {
        if (adCreativeCollection == null) {
            throw new StorageBackendException(
                    "mongo", "MongoDB collection is not available (client may not be connected)");
        }
    }

    /**
     * Convert a MongoDB Document into an AdCreative POJO.
     */
    @SuppressWarnings("unchecked")
    private AdCreative documentToAdCreative(Document doc) {
        if (doc == null) {
            return null;
        }

        AdCreative.AdCreativeBuilder builder = AdCreative.builder();

        // Top-level fields
        builder.id(doc.getObjectId("_id") != null ? doc.getObjectId("_id").toHexString() : null);
        builder.adId(doc.getString("ad_id"));
        builder.advertiserId(doc.getString("advertiser_id"));
        builder.campaignId(doc.getString("campaign_id"));
        builder.title(doc.getString("title"));
        builder.status(doc.getString("status"));

        // Content nested object
        Document contentDoc = doc.get("content", Document.class);
        if (contentDoc != null) {
            AdCreative.Content.ContentBuilder contentBuilder = AdCreative.Content.builder();
            contentBuilder.type(contentDoc.getString("type"));
            contentBuilder.text(contentDoc.getString("text"));
            contentBuilder.video(contentDoc.getString("video"));
            contentBuilder.landingUrl(contentDoc.getString("landing_url"));

            // Images array
            List<Document> imageDocs = (List<Document>) contentDoc.get("images");
            if (imageDocs != null) {
                List<AdCreative.Content.ImageSpec> images = imageDocs.stream()
                        .map(img -> AdCreative.Content.ImageSpec.builder()
                                .url(img.getString("url"))
                                .width(img.getInteger("width"))
                                .height(img.getInteger("height"))
                                .build())
                        .collect(Collectors.toList());
                contentBuilder.images(images);
            }

            builder.content(contentBuilder.build());
        }

        // Targeting nested object
        Document targetingDoc = doc.get("targeting", Document.class);
        if (targetingDoc != null) {
            AdCreative.Targeting.TargetingBuilder targetingBuilder = AdCreative.Targeting.builder();
            targetingBuilder.crowdIds((List<String>) targetingDoc.get("crowd_ids"));
            targetingBuilder.cities((List<String>) targetingDoc.get("cities"));
            targetingBuilder.mealTimes((List<String>) targetingDoc.get("meal_times"));
            targetingBuilder.budgetType(targetingDoc.getString("budget_type"));
            targetingBuilder.bidPrice(readDouble(targetingDoc, "bid_price"));
            builder.targeting(targetingBuilder.build());
        }

        // Stats nested object
        Document statsDoc = doc.get("stats", Document.class);
        if (statsDoc != null) {
            AdCreative.Stats.StatsBuilder statsBuilder = AdCreative.Stats.builder();
            // BSON numeric fields may be stored as Integer (e.g. impressions=114713) rather
            // than Long/Double; Document.getLong()/getDouble() throw ClassCastException when the
            // stored type doesn't exactly match. Read via Number and widen so both work.
            Long impressions = readLong(statsDoc, "impressions");
            statsBuilder.impressions(impressions != null ? impressions : 0L);
            Long clicks = readLong(statsDoc, "clicks");
            statsBuilder.clicks(clicks != null ? clicks : 0L);
            Long orders = readLong(statsDoc, "orders");
            statsBuilder.orders(orders != null ? orders : 0L);
            statsBuilder.spend(readDouble(statsDoc, "spend"));
            statsBuilder.ctr(readDouble(statsDoc, "ctr"));
            builder.stats(statsBuilder.build());
        }

        // Timestamps
        Date createTime = doc.getDate("create_time");
        if (createTime != null) {
            builder.createTime(LocalDateTime.ofInstant(createTime.toInstant(), ZoneId.of("UTC")));
        }
        Date updateTime = doc.getDate("update_time");
        if (updateTime != null) {
            builder.updateTime(LocalDateTime.ofInstant(updateTime.toInstant(), ZoneId.of("UTC")));
        }

        return builder.build();
    }
}
