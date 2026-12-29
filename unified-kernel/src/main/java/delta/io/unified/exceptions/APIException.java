package delta.io.unified.exceptions;


/** A failure in the Java binding runtime. */
public class APIException extends RuntimeException {
    public APIException(String message) {
        super(message);
    }

    public APIException(String message, Throwable cause) {
        super(message, cause);
    }
}
