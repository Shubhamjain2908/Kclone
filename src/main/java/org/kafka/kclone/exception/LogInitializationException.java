package org.kafka.kclone.exception;

public class LogInitializationException extends RuntimeException {
  public LogInitializationException(String message, Throwable cause) {
    super(message, cause);
  }
}
