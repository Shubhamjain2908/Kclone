package org.kafka.kclone.topic;

import java.util.List;
import lombok.Getter;
import org.kafka.kclone.log.Log;
import org.kafka.kclone.log.Message;

@Getter
public class Partition {
  private int id;
  private Log log;

  public Partition(int id, String logFilePath) {
    this.id = id;
    this.log = new Log(logFilePath);
  }

  public long appendMessage(String messagePayload) {
    return log.append(messagePayload);
  }

  public List<Message> readMessages(long startingOffset) {
    return log.read(startingOffset);
  }

  public long getCurrentOffset() {
    return log.getCurrentOffset();
  }
}
