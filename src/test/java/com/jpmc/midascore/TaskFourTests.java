package com.jpmc.midascore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.UserRepository;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1, brokerProperties = {"listeners=PLAINTEXT://localhost:9092", "port=9092"})
public class TaskFourTests {

    private static final Logger logger = LoggerFactory.getLogger(TaskFourTests.class);

    @Autowired private KafkaProducer kafkaProducer;
    @Autowired private UserPopulator userPopulator;
    @Autowired private FileLoader fileLoader;
    @Autowired private UserRepository userRepository;
    @Autowired private ObjectMapper objectMapper;

    @Test
    void task_four_verifier() throws Exception {
        // Seed users
        userPopulator.populate();

        // Load transactions (each line may be JSON or "senderId, recipientId, amount")
        String[] lines = fileLoader.loadStrings("/test_data/alskdjfh.fhdjsk");
        for (String line : lines) {
            if (line == null) continue;
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#")) continue; // skip blanks / comments

            Transaction txn = parseLineToTransaction(line);
            if (txn == null) {
                logger.warn("Skipping malformed transaction line: {}", line);
                continue;
            }
            kafkaProducer.send(txn);
        }

        // Let the consumer process
        Thread.sleep(3000);

        // Log Wilbur's balance (raw + floored)
        UserRecord wilbur = userRepository.findByNameIgnoreCase("wilbur");
        if (wilbur != null) {
            float bal = wilbur.getBalance();
            long floored = (long) Math.floor(bal);
            logger.info(">>> Wilbur balance (raw): {}", bal);
            logger.info(">>> Wilbur balance (rounded down): {}", floored);
        } else {
            logger.warn("Wilbur not found. Did UserPopulator create him?");
        }

        logger.info("----------------------------------------------------------");
        logger.info("Kill this test once you have the number above.");
        while (true) {
            Thread.sleep(20000);
            logger.info("...");
        }
    }

    // --- Helpers ---

    /**
     * Accept JSON or CSV: "senderId, recipientId, amount"
     */
    private Transaction parseLineToTransaction(String line) {
        // Try JSON first
        if (looksLikeJson(line)) {
            try {
                return objectMapper.readValue(line, Transaction.class);
            } catch (Exception ignored) {
                // fall through to CSV parsing
            }
        }
        // Try CSV: a,b,c (allow spaces)
        try {
            String[] parts = line.split("\\s*,\\s*");
            if (parts.length != 3) return null;

            long senderId = Long.parseLong(parts[0]);
            long recipientId = Long.parseLong(parts[1]);
            float amount = Float.parseFloat(parts[2]);

            Transaction t = new Transaction();
            // Use setters so we don't rely on a specific constructor
            t.setSenderId(senderId);
            t.setRecipientId(recipientId);
            t.setAmount(amount);
            return t;
        } catch (Exception e) {
            logger.debug("Failed to parse CSV transaction line '{}': {}", line, e.getMessage());
            return null;
        }
    }

    private boolean looksLikeJson(String s) {
        return (s.startsWith("{") && s.endsWith("}")) || (s.startsWith("[") && s.endsWith("]"));
    }
}
