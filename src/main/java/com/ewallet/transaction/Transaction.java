package com.ewallet.transaction;

/**
 * Represents a fund transfer transaction.
 * Implements Comparable for FIFO ordering based on timestamp.
 */
public class Transaction implements Comparable<Transaction> {
    private final String transactionId;
    private final String fromAccountId;
    private final String toAccountId;
    private final long amount;
    private final long timestamp;
    private final TransactionStatus status;

    public enum TransactionStatus {
        PENDING,
        PREPARED,
        COMMITTED,
        ABORTED
    }

    public Transaction(String transactionId, String fromAccountId, String toAccountId, long amount) {
        this.transactionId = transactionId;
        this.fromAccountId = fromAccountId;
        this.toAccountId = toAccountId;
        this.amount = amount;
        this.timestamp = System.nanoTime();
        this.status = TransactionStatus.PENDING;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public String getFromAccountId() {
        return fromAccountId;
    }

    public String getToAccountId() {
        return toAccountId;
    }

    public long getAmount() {
        return amount;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public TransactionStatus getStatus() {
        return status;
    }

    /**
     * FIFO ordering: sort by timestamp, then by transaction ID for determinism.
     */
    @Override
    public int compareTo(Transaction other) {
        if (this.timestamp != other.timestamp) {
            return Long.compare(this.timestamp, other.timestamp);
        }
        return this.transactionId.compareTo(other.transactionId);
    }

    @Override
    public String toString() {
        return String.format("Transaction{id='%s', from='%s', to='%s', amount=%d, timestamp=%d, status=%s}",
                transactionId, fromAccountId, toAccountId, amount, timestamp, status);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Transaction that = (Transaction) o;
        return transactionId.equals(that.transactionId);
    }

    @Override
    public int hashCode() {
        return transactionId.hashCode();
    }
}
