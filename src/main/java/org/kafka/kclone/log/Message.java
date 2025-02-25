package org.kafka.kclone.log;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;

@Getter
@ToString
@AllArgsConstructor
public class Message {
  private long offset;
  private String payload;
}
