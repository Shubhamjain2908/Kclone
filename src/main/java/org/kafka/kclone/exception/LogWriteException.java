package org.kafka.kclone.exception;

public class LogWriteException extends RuntimeException {
  public LogWriteException(String message, Throwable cause) {
    super(message, cause);
  }
}
