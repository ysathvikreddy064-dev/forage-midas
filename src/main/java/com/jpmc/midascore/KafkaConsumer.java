package com.jpmc.midascore;

import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Incentive;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.repository.UserRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

@Service
public class KafkaConsumer {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);

    private final UserRepository userRepository;
    private final TransactionRecordRepository transactionRecordRepository;
    private final IncentiveClient incentiveClient;

    public KafkaConsumer(UserRepository userRepository,
                         TransactionRecordRepository transactionRecordRepository,
                         IncentiveClient incentiveClient) {
        this.userRepository = userRepository;
        this.transactionRecordRepository = transactionRecordRepository;
        this.incentiveClient = incentiveClient;
    }

    @KafkaListener(topics = "${general.kafka-topic}", groupId = "midas-core")
    @Transactional
    public void listen(Transaction transaction) {
        logger.info("Received transaction: {}", transaction);

        Optional<UserRecord> senderOpt = userRepository.findById(transaction.getSenderId());
        Optional<UserRecord> recipientOpt = userRepository.findById(transaction.getRecipientId());

        if (senderOpt.isEmpty() || recipientOpt.isEmpty()) {
            logger.warn("Invalid user(s) in transaction. Discarded. senderId={}, recipientId={}",
                    transaction.getSenderId(), transaction.getRecipientId());
            return;
        }

        UserRecord sender = senderOpt.get();
        UserRecord recipient = recipientOpt.get();

        // Basic validation
        if (sender.getBalance() < transaction.getAmount()) {
            logger.warn("Insufficient balance for transaction. Discarded. senderId={}, senderBalance={}, amount={}",
                    sender.getId(), sender.getBalance(), transaction.getAmount());
            return;
        }

        // === NEW: Fetch incentive from Incentive API ===
        float incentiveAmt = 0.0f;
        try {
            Incentive incentive = incentiveClient.fetchIncentive(transaction);
            if (incentive != null && incentive.getAmount() > 0.0f) {
                incentiveAmt = incentive.getAmount();
            }
        } catch (Exception e) {
            // Defensive fallback: treat API failure as 0 incentive
            logger.error("Failed to fetch incentive from Incentive API. Proceeding with 0 incentive. Error: {}", e.getMessage());
        }

        // === Apply balances per requirements ===
        // - Sender: deduct ONLY the transaction amount
        // - Recipient: add transaction amount + incentive
        sender.setBalance(sender.getBalance() - transaction.getAmount());
        recipient.setBalance(recipient.getBalance() + transaction.getAmount() + incentiveAmt);

        // Persist user balances first
        userRepository.save(sender);
        userRepository.save(recipient);

        // Persist transaction record INCLUDING the incentive
        TransactionRecord record = new TransactionRecord(
                sender,
                recipient,
                transaction.getAmount(),
                incentiveAmt
        );
        transactionRecordRepository.save(record);

        logger.info("Transaction processed. amount={}, incentive={}", transaction.getAmount(), incentiveAmt);
    }
}
