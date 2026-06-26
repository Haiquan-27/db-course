package com.db.course.mydata.service;

import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

/**
 * Validates the student id extracted from the {@code X-Student-Id} header
 * before it is interpolated into any SQL, file path, topic name or redis key.
 *
 * <p>The whitelist pattern {@code ^[a-z0-9_-]+$} is intentionally tight:
 * only lowercase letters, digits, underscore and hyphen. This rules out every
 * character that could break out of an SQL identifier ({@code .}, {@code `},
 * space, semicolon), a filesystem path ({@code /}, {@code ..}), a Kafka topic
 * ({@code /}, control chars) or a Redis key (whitespace, newline).
 */
@Component
public final class StudentIdValidator {

    /** Whitelist: lowercase alphanumerics, underscore, hyphen. 1-64 chars. */
    public static final Pattern ID_PATTERN = Pattern.compile("^[a-z0-9_-]{1,64}$");

    private StudentIdValidator() {
    }

    /**
     * @return {@code null} if the id is valid; otherwise a human-readable error
     *         message describing why it was rejected.
     */
    public static String validate(String id) {
        if (id == null || id.isEmpty()) {
            return "missing X-Student-Id header";
        }
        // Reject any leading/trailing whitespace that a careless client might add.
        String trimmed = id.trim();
        if (trimmed.isEmpty()) {
            return "missing X-Student-Id header";
        }
        if (!ID_PATTERN.matcher(trimmed).matches()) {
            return "invalid id: must match " + ID_PATTERN.pattern()
                    + " (lowercase letters, digits, underscore or hyphen)";
        }
        return null;
    }

    /**
     * Convenience: returns the canonical (trimmed) id if valid, or throws
     * {@link IllegalArgumentException} with the validation message otherwise.
     */
    public static String requireValid(String id) {
        String err = validate(id);
        if (err != null) {
            throw new IllegalArgumentException(err);
        }
        return id.trim();
    }
}
