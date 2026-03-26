package com.ewallet.account;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Represents a bank account in the e-wallet system.
 * Thread-safe implementation using atomic operations.
 */
public class Account {
    private final String accountId;
    private final String customerName;
    private final AtomicLong balance;
    private final int partitionId;
    private final AtomicLong version;
    private final long createdTimestamp;

    public Account(String accountId, String customerName, long initialBalance, int partitionId) {
        this.accountId = accountId;
        this.customerName = customerName;
        this.balance = new AtomicLong(initialBalance);
        this.partitionId = partitionId;
        this.version = new AtomicLong(0);
        this.createdTimestamp = System.currentTimeMillis();
    }

    public String getAccountId() {
        return accountId;
    }

    public String getCustomerName() {
        return customerName;
    }

    public long getBalance() {
        return balance.get();
    }

    public void setBalance(long newBalance) {
        this.balance.set(newBalance);
        this.version.incrementAndGet();
    }

    public boolean debit(long amount) {
        long current = balance.get();
        if (current >= amount) {
            balance.addAndGet(-amount);
            version.incrementAndGet();
            return true;
        }
        return false;
    }

    public void credit(long amount) {
        balance.addAndGet(amount);
        version.incrementAndGet();
    }

    public int getPartitionId() {
        return partitionId;
    }

    public long getVersion() {
        return version.get();
    }

    public long getCreatedTimestamp() {
        return createdTimestamp;
    }

    public com.ewallet.grpc.Account toProto() {
        return com.ewallet.grpc.Account.newBuilder()
                .setAccountId(accountId)
                .setCustomerName(customerName)
                .setBalance(balance.get())
                .setPartitionId(partitionId)
                .setVersion(version.get())
                .setCreatedTimestamp(createdTimestamp)
                .build();
    }

    @Override
    public String toString() {
        return String.format("Account{id='%s', name='%s', balance=%d, partition=%d, version=%d}",
                accountId, customerName, balance.get(), partitionId, version.get());
    }
}
