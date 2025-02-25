package org.kafka.kclone.exception;

public class LogReadException extends RuntimeException {
  public LogReadException(String message, Throwable cause) {
    super(message, cause);
  }
}
