package io.github.yasaswinivardhireddy.headgate.port;

/** Where work that runs elsewhere has got to. */
public record Progress<T>(Status status, String message, T result) {

    public enum Status { ACTIVE, SUCCEEDED, FAILED }

    public static <T> Progress<T> active() {
        return new Progress<>(Status.ACTIVE, null, null);
    }

    public static <T> Progress<T> succeeded(T result) {
        return new Progress<>(Status.SUCCEEDED, null, result);
    }

    public static <T> Progress<T> failed(String message) {
        return new Progress<>(Status.FAILED, message == null ? "no reason given" : message, null);
    }
}
