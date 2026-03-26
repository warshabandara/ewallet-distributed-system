package com.ewallet.account;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages account creation, retrieval, and operations.
 * Thread-safe with fine-grained locking per account.
 */
public class AccountManager {
    private static final Logger logger = LoggerFactory.getLogger(AccountManager.class);

    private final ConcurrentHashMap<String, Account> accounts;
    private final ConcurrentHashMap<String, ReentrantLock> accountLocks;
    private final int partitionId;
    private final AtomicLong accountCounter;

    public AccountManager(int partitionId) {
        this.accounts = new ConcurrentHashMap<>();
        this.accountLocks = new ConcurrentHashMap<>();
        this.partitionId = partitionId;
        this.accountCounter = new AtomicLong(partitionId * 1000000L);
    }

    /**
     * Create a new account with a unique account ID.
     */
    public Account createAccount(String customerName, long initialBalance) {
        long accountNumber = accountCounter.incrementAndGet();
        String accountId = String.format("P%d-%07d", partitionId, accountNumber);

        Account account = new Account(accountId, customerName, initialBalance, partitionId);
        accounts.put(accountId, account);
        accountLocks.put(accountId, new ReentrantLock(true)); // Fair lock

        logger.info("ACCOUNT_CREATED: partition={}, account_id={}, customer={}, balance={}",
                partitionId, accountId, customerName, initialBalance);

        return account;
    }

    /**
     * Get account by ID.
     */
    public Account getAccount(String accountId) {
        return accounts.get(accountId);
    }

    /**
     * Check if account exists.
     */
    public boolean accountExists(String accountId) {
        return accounts.containsKey(accountId);
    }

    /**
     * Get account balance.
     */
    public Long getBalance(String accountId) {
        Account account = accounts.get(accountId);
        return account != null ? account.getBalance() : null;
    }

    /**
     * Transfer funds between two accounts within the same partition.
     * Uses deadlock prevention through lock ordering.
     */
    public boolean transferWithinPartition(String fromAccountId, String toAccountId, long amount) {
        // Deadlock prevention: acquire locks in sorted order
        String[] sorted = {fromAccountId, toAccountId};
        Arrays.sort(sorted);

        ReentrantLock lock1 = accountLocks.get(sorted[0]);
        ReentrantLock lock2 = accountLocks.get(sorted[1]);

        if (lock1 == null || lock2 == null) {
            logger.error("TRANSFER_FAILED: One or both accounts do not exist");
            return false;
        }

        lock1.lock();
        try {
            lock2.lock();
            try {
                Account fromAccount = accounts.get(fromAccountId);
                Account toAccount = accounts.get(toAccountId);

                if (fromAccount == null || toAccount == null) {
                    logger.error("TRANSFER_FAILED: Account not found");
                    return false;
                }

                if (fromAccount.getBalance() < amount) {
                    logger.warn("TRANSFER_FAILED: Insufficient balance in account {}", fromAccountId);
                    return false;
                }

                // Perform atomic transfer
                fromAccount.debit(amount);
                toAccount.credit(amount);

                logger.info("TRANSFER_SUCCESS: from={}, to={}, amount={}, from_balance={}, to_balance={}",
                        fromAccountId, toAccountId, amount, fromAccount.getBalance(), toAccount.getBalance());

                return true;
            } finally {
                lock2.unlock();
            }
        } finally {
            lock1.unlock();
        }
    }

    /**
     * Prepare for a transaction (2PC prepare phase).
     */
    public boolean prepareTransaction(String accountId, long amount, boolean isDebit) {
        ReentrantLock lock = accountLocks.get(accountId);
        if (lock == null) {
            return false;
        }

        Account account = accounts.get(accountId);
        if (account == null) {
            return false;
        }

        if (isDebit && account.getBalance() < amount) {
            logger.warn("PREPARE_FAILED: Insufficient balance for account {}", accountId);
            return false;
        }

        logger.info("PREPARE_SUCCESS: account={}, amount={}, isDebit={}", accountId, amount, isDebit);
        return true;
    }

    /**
     * Execute debit operation (locked externally).
     */
    public boolean executeDebit(String accountId, long amount) {
        Account account = accounts.get(accountId);
        if (account == null) {
            return false;
        }
        return account.debit(amount);
    }

    /**
     * Execute credit operation (locked externally).
     */
    public void executeCredit(String accountId, long amount) {
        Account account = accounts.get(accountId);
        if (account != null) {
            account.credit(amount);
        }
    }

    /**
     * Get lock for an account.
     */
    public ReentrantLock getAccountLock(String accountId) {
        return accountLocks.get(accountId);
    }

    /**
     * Get all accounts (for testing/debugging).
     */
    public Map<String, Account> getAllAccounts() {
        return new ConcurrentHashMap<>(accounts);
    }

    /**
     * Get total number of accounts.
     */
    public int getAccountCount() {
        return accounts.size();
    }
}
