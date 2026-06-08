package com.db.course.common.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation to mark components or methods with a specific storage backend identifier.
 * Used in conjunction with Spring's {@code @Profile} mechanism to select
 * the appropriate storage implementation (e.g. HBase, MySQL, Neo4j, MongoDB).
 * <p>
 * Example usage:
 * <pre>{@code
 * @Service
 * @Profile("hbase")
 * @StorageBackend("hbase")
 * public class CrowdQueryServiceHBaseImpl implements CrowdQueryService {
 *     // ...
 * }
 * }</pre>
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface StorageBackend {

    /**
     * The storage backend identifier.
     * Standard values: "hbase", "mysql", "neo4j", "mongodb", "redis", "hive".
     */
    String value();
}
