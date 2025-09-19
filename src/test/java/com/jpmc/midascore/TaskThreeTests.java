package com.jpmc.midascore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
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
@EmbeddedKafka(partitions = 1, brokerProperties = {
    "listeners=PLAINTEXT://localhost:9092",
    "port=9092"
})
public class TaskThreeTests {
    static final Logger logger = LoggerFactory.getLogger(TaskThreeTests.class);

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private UserPopulator userPopulator;

    @Autowired
    private FileLoader fileLoader;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private TransactionRecordRepository transactionRepository;

    @Test
    void task_three_verifier() throws Exception {
        userPopulator.populate();

        String[] transactionLines = fileLoader.loadStrings("/test_data/mnbvcxz.vbnm");
        long totalTransactions = transactionLines.length;

        // Send all transactions to Kafka
        for (String transactionLine : transactionLines) {
            String[] parts = transactionLine.trim().split("\\s*,\\s*");
            long senderId = Long.parseLong(parts[0]);
            long recipientId = Long.parseLong(parts[1]);
            float amount = Float.parseFloat(parts[2]);
            Transaction transaction = new Transaction(senderId, recipientId, amount);
            kafkaProducer.send(transaction);
        }

        // Wait until all transactions are processed or discarded
        long processed = 0;
        while (processed < totalTransactions) {
            processed = transactionRepository.count();
            logger.info("Processed transactions so far: " + processed + "/" + totalTransactions);
            Thread.sleep(2000);
        }

        // After processing, print balances of all users (or specific ones)
        logger.info("All transactions processed. Printing user balances:");

        userRepository.findAll().forEach(user -> {
            logger.info("User '{}' (id={}): balance = {}", user.getName(), user.getId(), user.getBalance());
        });

        // Or specifically check Waldorf:
        UserRecord waldorf = userRepository.findByNameIgnoreCase("Waldorf");
        if (waldorf != null) {
            logger.info("Waldorf's final balance: {}", waldorf.getBalance());
        } else {
            logger.warn("Waldorf user not found!");
        }
    }
}
