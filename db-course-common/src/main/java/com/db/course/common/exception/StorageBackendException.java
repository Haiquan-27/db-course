package com.db.course.common.exception;

/**
 * Exception thrown when a storage backend (HBase, MongoDB, Neo4j, etc.)
 * is unreachable or fails to process a query. Carries a user-friendly message
 * and the original storage backend name for diagnostics.
 */
public class StorageBackendException extends RuntimeException {

    private final String backend;
    private final boolean retryable;

    public StorageBackendException(String backend, String message) {
        this(backend, message, null, true);
    }

    public StorageBackendException(String backend, String message, Throwable cause) {
        this(backend, message, cause, true);
    }

    public StorageBackendException(String backend, String message, Throwable cause, boolean retryable) {
        super("[" + backend + "] " + message, cause);
        this.backend = backend;
        this.retryable = retryable;
    }

    public String getBackend() {
        return backend;
    }

    public boolean isRetryable() {
        return retryable;
    }
}
