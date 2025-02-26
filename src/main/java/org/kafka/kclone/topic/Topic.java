package org.kafka.kclone.topic;

import lombok.Getter;

@Getter
public class Topic {
  private String name;
  private Partition partition; // For simplicity, one partition per topic

  public Topic(String name, String logDirectory) {
    this.name = name;
    // For now, topic name will be part of the log file path
    String logFilePath = logDirectory + "/" + name + "-0.log"; // -0 for partition ID 0
    this.partition = new Partition(0, logFilePath); // Partition ID is always 0 in this version
  }
}
