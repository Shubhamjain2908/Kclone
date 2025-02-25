package org.kafka.kclone.log;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.kafka.kclone.exception.LogInitializationException;
import org.kafka.kclone.exception.LogWriteException;

@Slf4j
@Getter
public class Log {
  private final String logFilePath;
  private long currentOffset = 0; // Start from 0

  public Log(String logFilePath) {
    this.logFilePath = logFilePath;
    initializeLogFile();
    currentOffset = getLastOffsetFromFile(); // Initialize offset from existing file
  }

  private void initializeLogFile() {
    File logFile = new File(logFilePath);
    if (!logFile.exists()) {
      try {
        boolean created = logFile.createNewFile();
        log.info("Created log file: {}", created);
      } catch (IOException e) {
        log.error("Error creating log file: {}", e.getMessage());
        throw new LogInitializationException("Failed to create log file", e);
      }
    }
  }

  // Appends a message to the log file and returns the assigned offset
  public long append(String messagePayload) {
    long offsetToAssign = currentOffset++; // Assign current offset and then increment
    Message message = new Message(offsetToAssign, messagePayload);
    writeMessageToFile(message);
    return offsetToAssign;
  }

  private void writeMessageToFile(Message message) {
    try (PrintWriter out = new PrintWriter(new BufferedWriter(new FileWriter(logFilePath, true)))) {
      out.println(formatMessage(message));
    } catch (IOException e) {
      log.error("Error appending to log file: {}", e.getMessage());
      throw new LogWriteException("Failed to write message", e);
    }
  }

  private String formatMessage(Message message) {
    return message.getOffset() + "|" + message.getPayload();
  }

  public List<Message> read(long startingOffset) {
    List<Message> messages = new ArrayList<>();
    try (FileReader fr = new FileReader(logFilePath); BufferedReader br = new BufferedReader(fr)) {
      String line;
      while ((line = br.readLine()) != null) {
        parseLogLine(line, startingOffset).ifPresent(messages::add);
      }
    } catch (IOException e) {
      log.error("Error reading from log file: {}", e.getMessage());
    }
    return messages;
  }

  private Optional<Message> parseLogLine(String line, long startingOffset) {
    String[] parts = line.split("\\|", 2);
    if (parts.length != 2) {
      log.error("Invalid log line format: {}", line);
      return Optional.empty();
    }
    try {
      long offset = Long.parseLong(parts[0]);
      if (offset >= startingOffset) {
        return Optional.of(new Message(offset, parts[1]));
      }
    } catch (NumberFormatException e) {
      log.error("Error parsing offset in log: {}", line);
    }
    return Optional.empty();
  }

  private long getLastOffsetFromFile() {
    long lastOffset = -1; // Default if file is empty or error
    File file = new File(logFilePath);
    if (!file.exists() || file.length() == 0) {
      return 0; // New or empty file starts at offset 0
    }
    try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
      if (raf.length() > 0) {
        long pointer = raf.length() - 1;
        while (pointer >= 0) {
          raf.seek(pointer);
          char c = (char) raf.readByte();
          if (c == '\n') {
            break;
          }
          pointer--;
        }
        String lastLine = raf.readLine();
        if (lastLine != null) {
          String[] parts = lastLine.split("\\|", 2);
          if (parts.length >= 1) { // At least offset should be there
            try {
              lastOffset = Long.parseLong(parts[0]);
              return lastOffset + 1; // Next offset should be one greater
            } catch (NumberFormatException e) {
              log.error("Error parsing offset from last line: {}", lastLine);
            }
          }
        }

      }
    } catch (IOException e) {
      log.error("Error reading last offset from file: {}", e.getMessage());
    }
    return Math.max(0, lastOffset); // Ensure we return at least 0 if error or empty file
  }
}
