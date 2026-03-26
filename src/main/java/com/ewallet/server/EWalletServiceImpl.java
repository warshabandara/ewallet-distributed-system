package com.ewallet.server;

import com.ewallet.account.Account;
import com.ewallet.account.AccountManager;
import com.ewallet.consensus.RaftNode;
import com.ewallet.grpc.*;
import com.ewallet.transaction.TwoPhaseCommitCoordinator;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.PriorityBlockingQueue;

/**
 * gRPC service for E-Wallet operations.
 */
public class EWalletServiceImpl extends EWalletServiceGrpc.EWalletServiceImplBase {
    private static final Logger logger = LoggerFactory.getLogger(EWalletServiceImpl.class);

    private final AccountManager accountManager;
    private final TwoPhaseCommitCoordinator twoPC;
    private final RaftNode raftNode;
    private final int partitionId;

    // FCFS queue for transactions ordered by timestamp
    private final PriorityBlockingQueue<TxEntry> txQueue = new PriorityBlockingQueue<>();

    private static class TxEntry implements Comparable<TxEntry> {
        String txId;
        long timestamp;
        TxEntry(String txId, long timestamp) {
            this.txId = txId;
            this.timestamp = timestamp;
        }
        @Override
        public int compareTo(TxEntry o) {
            return Long.compare(this.timestamp, o.timestamp);
        }
    }

    public EWalletServiceImpl(AccountManager accountManager, TwoPhaseCommitCoordinator twoPC,
                              RaftNode raftNode, int partitionId) {
        this.accountManager = accountManager;
        this.twoPC = twoPC;
        this.raftNode = raftNode;
        this.partitionId = partitionId;
    }

    @Override
    public void createAccount(CreateAccountRequest request, StreamObserver<CreateAccountResponse> response) {
        logger.info("CreateAccount: name={}, balance={}", request.getCustomerName(), request.getInitialBalance());

        // Only leader handles writes
        if (!raftNode.isLeader()) {
            response.onNext(CreateAccountResponse.newBuilder()
                    .setSuccess(false)
                    .setMessage("Not leader, try another replica")
                    .build());
            response.onCompleted();
            return;
        }

        try {
            if (request.getCustomerName().isEmpty()) {
                response.onNext(CreateAccountResponse.newBuilder()
                        .setSuccess(false).setMessage("Name required").build());
                response.onCompleted();
                return;
            }

            if (request.getInitialBalance() < 0) {
                response.onNext(CreateAccountResponse.newBuilder()
                        .setSuccess(false).setMessage("Balance cannot be negative").build());
                response.onCompleted();
                return;
            }

            Account account = accountManager.createAccount(request.getCustomerName(), request.getInitialBalance());

            response.onNext(CreateAccountResponse.newBuilder()
                    .setSuccess(true)
                    .setAccountId(account.getAccountId())
                    .setPartitionId(account.getPartitionId())
                    .setMessage("Account created")
                    .setVersion(account.getVersion())
                    .build());
            response.onCompleted();

        } catch (Exception e) {
            logger.error("CreateAccount error", e);
            response.onNext(CreateAccountResponse.newBuilder()
                    .setSuccess(false).setMessage(e.getMessage()).build());
            response.onCompleted();
        }
    }

    @Override
    public void getBalance(BalanceRequest request, StreamObserver<BalanceResponse> response) {
        logger.info("GetBalance: account={}", request.getAccountId());

        try {
            Account account = accountManager.getAccount(request.getAccountId());

            if (account == null) {
                response.onNext(BalanceResponse.newBuilder()
                        .setSuccess(false).setMessage("Account not found").build());
                response.onCompleted();
                return;
            }

            response.onNext(BalanceResponse.newBuilder()
                    .setSuccess(true)
                    .setBalance(account.getBalance())
                    .setAccountId(account.getAccountId())
                    .setVersion(account.getVersion())
                    .setMessage("OK")
                    .build());
            response.onCompleted();

        } catch (Exception e) {
            logger.error("GetBalance error", e);
            response.onNext(BalanceResponse.newBuilder()
                    .setSuccess(false).setMessage(e.getMessage()).build());
            response.onCompleted();
        }
    }

    @Override
    public void transferFunds(TransferRequest request, StreamObserver<TransferResponse> response) {
        String txId = request.getTransactionId().isEmpty() ? UUID.randomUUID().toString() : request.getTransactionId();
        long timestamp = request.getTimestamp() > 0 ? request.getTimestamp() : System.currentTimeMillis();

        logger.info("Transfer: {} -> {}, amount={}, txId={}",
                request.getFromAccountId(), request.getToAccountId(), request.getAmount(), txId);

        long startTime = System.currentTimeMillis();

        // Only leader handles writes
        if (!raftNode.isLeader()) {
            response.onNext(TransferResponse.newBuilder()
                    .setSuccess(false)
                    .setTransactionId(txId)
                    .setMessage("Not leader, try another replica")
                    .build());
            response.onCompleted();
            return;
        }

        try {
            if (request.getAmount() <= 0) {
                response.onNext(TransferResponse.newBuilder()
                        .setSuccess(false).setTransactionId(txId).setMessage("Amount must be positive").build());
                response.onCompleted();
                return;
            }

            if (request.getFromAccountId().equals(request.getToAccountId())) {
                response.onNext(TransferResponse.newBuilder()
                        .setSuccess(false).setTransactionId(txId).setMessage("Cannot transfer to same account").build());
                response.onCompleted();
                return;
            }

            // FCFS: queue by timestamp
            TxEntry entry = new TxEntry(txId, timestamp);
            txQueue.offer(entry);

            // Wait for turn (simple FCFS)
            while (txQueue.peek() != null && !txQueue.peek().txId.equals(txId)) {
                Thread.sleep(1);
            }

            try {
                int srcPartition = extractPartition(request.getFromAccountId());
                int dstPartition = extractPartition(request.getToAccountId());

                boolean success;
                long newBalance = 0;

                if (srcPartition == dstPartition && srcPartition == partitionId) {
                    // Same partition transfer
                    success = accountManager.transferWithinPartition(
                            request.getFromAccountId(), request.getToAccountId(), request.getAmount());
                    if (success) {
                        Account acc = accountManager.getAccount(request.getFromAccountId());
                        newBalance = acc != null ? acc.getBalance() : 0;
                    }
                } else {
                    // Cross-partition transfer using 2PC
                    success = twoPC.executeCrossPartitionTransfer(txId,
                            request.getFromAccountId(), request.getToAccountId(),
                            request.getAmount(), srcPartition, dstPartition);
                    if (success) {
                        Account acc = accountManager.getAccount(request.getFromAccountId());
                        newBalance = acc != null ? acc.getBalance() : 0;
                    }
                }

                long duration = System.currentTimeMillis() - startTime;

                response.onNext(TransferResponse.newBuilder()
                        .setSuccess(success)
                        .setTransactionId(txId)
                        .setMessage(success ? "Transfer completed" : "Transfer failed")
                        .setDurationMs(duration)
                        .setNewBalance(newBalance)
                        .build());
                response.onCompleted();

            } finally {
                txQueue.remove(entry);
            }

        } catch (Exception e) {
            logger.error("Transfer error", e);
            response.onNext(TransferResponse.newBuilder()
                    .setSuccess(false).setTransactionId(txId).setMessage(e.getMessage()).build());
            response.onCompleted();
        }
    }

    @Override
    public void getAccountInfo(AccountInfoRequest request, StreamObserver<AccountInfoResponse> response) {
        logger.info("GetAccountInfo: account={}", request.getAccountId());

        try {
            Account account = accountManager.getAccount(request.getAccountId());

            if (account == null) {
                response.onNext(AccountInfoResponse.newBuilder()
                        .setSuccess(false).setMessage("Account not found").build());
                response.onCompleted();
                return;
            }

            response.onNext(AccountInfoResponse.newBuilder()
                    .setSuccess(true)
                    .setAccount(account.toProto())
                    .setMessage("OK")
                    .build());
            response.onCompleted();

        } catch (Exception e) {
            logger.error("GetAccountInfo error", e);
            response.onNext(AccountInfoResponse.newBuilder()
                    .setSuccess(false).setMessage(e.getMessage()).build());
            response.onCompleted();
        }
    }

    private int extractPartition(String accountId) {
        try {
            return Integer.parseInt(accountId.split("-")[0].substring(1));
        } catch (Exception e) {
            return -1;
        }
    }
}
