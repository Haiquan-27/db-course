package com.db.course.common.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation to mark methods that should be automatically tracked
 * as track events. Can be used on controller or service methods
 * to trigger event logging via AOP.
 * <p>
 * The event type can be specified as the annotation value.
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface TrackEventLog {

    /**
     * The event type to record (e.g. "page_view", "click", "order").
     * If empty, the implementation should infer the type from context.
     */
    String value() default "";

    /**
     * Whether to include request parameters in the track event data.
     */
    boolean includeParams() default true;

    /**
     * Additional tags or metadata to attach to the event.
     */
    String[] tags() default {};
}
