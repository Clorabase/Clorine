package com.clorabase.clorine;

import java.io.Serial;

/** Unchecked exception for invalid cache operations and unrecoverable cache failures. */
public class CacheException extends RuntimeException {
    @Serial
    private static final long serialVersionUID = 1L;

    public CacheException(String message) {
        super(message);
    }

    public CacheException(String message, Throwable cause) {
        super(message, cause);
    }
}
