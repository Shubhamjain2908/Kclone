package org.kafka.kclone.broker;

import java.io.File;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.kafka.kclone.log.Message;
import org.kafka.kclone.topic.Partition;
import org.kafka.kclone.topic.Topic;
import org.springframework.stereotype.Component;

@Slf4j
@Getter
@Component
public class Broker {
  private final Map<String, Topic> topics;
  private String logDirectory = "kafka-logs";

  public Broker() {
    this.topics = new HashMap<>();
    createLogDirectory();
  }

  private void createLogDirectory() {
    File directory = new File(logDirectory);
    if (!directory.exists()) {
      if (directory.mkdirs()) { // creates directory and parent directories if needed
        log.info("Log directory created: {}", logDirectory);
      } else {
        log.error("Failed to create log directory: {}", logDirectory);
      }
    }
  }

  // Create a topic if it doesn't exist
  public void createTopic(String topicName) {
    if (!topics.containsKey(topicName)) {
      Topic newTopic = new Topic(topicName, logDirectory);
      topics.put(topicName, newTopic);
      log.info("Topic created: {}", topicName);
    } else {
      log.info("Topic already exists: {}", topicName);
    }
  }

  public long appendMessage(String topicName, String messagePayload) {
    Topic topic = topics.get(topicName);
    if (topic == null) {
      log.error("Topic not found: {}", topicName);
      return -1; // Indicate error
    }
    Partition partition = topic.getPartition(); // For now, always get the single partition
    return partition.appendMessage(messagePayload);
  }

  public List<Message> readMessages(String topicName, long offset) {
    Topic topic = topics.get(topicName);
    if (topic == null) {
      log.error("Topic not found: {}", topicName);
      return List.of(); // Return empty list if topic not found
    }
    Partition partition = topic.getPartition(); // Again, single partition for now
    return partition.readMessages(offset);
  }

  public long getCurrentOffset(String topicName) {
    Topic topic = topics.get(topicName);
    if (topic == null) {
      return -1; // Indicate topic not found or error
    }
    return topic.getPartition().getCurrentOffset();
  }

  public void listTopics() {
    if (topics.isEmpty()) {
      log.info("No topics created yet.");
    } else {
      log.info("Topics:");
      for (String topicName : topics.keySet()) {
        log.info("- {}", topicName);
      }
    }
  }

  public void setLogDirectory(String logDirectory) {
    this.logDirectory = logDirectory;
    createLogDirectory(); // Re-ensure log directory exists if changed
  }
}
