package com.ewallet.server;

import com.ewallet.account.AccountManager;
import com.ewallet.grpc.*;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * gRPC service implementation for Two-Phase Commit coordination.
 */
public class TransactionCoordinatorImpl extends TransactionCoordinatorGrpc.TransactionCoordinatorImplBase {
    private static final Logger logger = LoggerFactory.getLogger(TransactionCoordinatorImpl.class);

    private final AccountManager accountManager;
    private final ConcurrentHashMap<String, PreparedTransaction> preparedTransactions;

    private static class PreparedTransaction {
        String accountId;
        long amount;
        boolean isDebit;
        long timestamp;
    }

    public TransactionCoordinatorImpl(AccountManager accountManager) {
        this.accountManager = accountManager;
        this.preparedTransactions = new ConcurrentHashMap<>();
    }

    @Override
    public void prepareTransfer(PrepareRequest request,
                               StreamObserver<PrepareResponse> responseObserver) {
        logger.info("2PC_PREPARE_REQUEST: tx_id={}, account={}, amount={}, isDebit={}",
                request.getTransactionId(), request.getAccountId(), request.getAmount(), request.getIsDebit());

        try {
            // Validate account exists
            if (!accountManager.accountExists(request.getAccountId())) {
                logger.warn("2PC_PREPARE_FAILED: Account {} does not exist", request.getAccountId());
                responseObserver.onNext(PrepareResponse.newBuilder()
                        .setVoteCommit(false)
                        .setReason("Account does not exist")
                        .build());
                responseObserver.onCompleted();
                return;
            }

            // Check if sufficient balance for debit
            if (request.getIsDebit()) {
                Long balance = accountManager.getBalance(request.getAccountId());
                if (balance == null || balance < request.getAmount()) {
                    logger.warn("2PC_PREPARE_FAILED: Insufficient balance in account {}", request.getAccountId());
                    responseObserver.onNext(PrepareResponse.newBuilder()
                            .setVoteCommit(false)
                            .setReason("Insufficient balance")
                            .build());
                    responseObserver.onCompleted();
                    return;
                }
            }

            // Store prepared transaction
            PreparedTransaction preparedTx = new PreparedTransaction();
            preparedTx.accountId = request.getAccountId();
            preparedTx.amount = request.getAmount();
            preparedTx.isDebit = request.getIsDebit();
            preparedTx.timestamp = System.currentTimeMillis();

            preparedTransactions.put(request.getTransactionId(), preparedTx);

            logger.info("2PC_PREPARE_SUCCESS: tx_id={}", request.getTransactionId());

            responseObserver.onNext(PrepareResponse.newBuilder()
                    .setVoteCommit(true)
                    .setReason("Ready to commit")
                    .build());
            responseObserver.onCompleted();

        } catch (Exception e) {
            logger.error("2PC_PREPARE_ERROR: tx_id={}, error={}", request.getTransactionId(), e.getMessage(), e);
            responseObserver.onNext(PrepareResponse.newBuilder()
                    .setVoteCommit(false)
                    .setReason("Error during prepare: " + e.getMessage())
                    .build());
            responseObserver.onCompleted();
        }
    }

    @Override
    public void commitTransfer(CommitRequest request,
                               StreamObserver<CommitResponse> responseObserver) {
        logger.info("2PC_COMMIT_REQUEST: tx_id={}", request.getTransactionId());

        try {
            PreparedTransaction preparedTx = preparedTransactions.get(request.getTransactionId());

            if (preparedTx == null) {
                logger.error("2PC_COMMIT_FAILED: No prepared transaction found for tx_id={}", request.getTransactionId());
                responseObserver.onNext(CommitResponse.newBuilder()
                        .setSuccess(false)
                        .build());
                responseObserver.onCompleted();
                return;
            }

            // Acquire lock and execute transaction
            ReentrantLock lock = accountManager.getAccountLock(preparedTx.accountId);
            if (lock == null) {
                logger.error("2PC_COMMIT_FAILED: Account lock not found for {}", preparedTx.accountId);
                responseObserver.onNext(CommitResponse.newBuilder()
                        .setSuccess(false)
                        .build());
                responseObserver.onCompleted();
                return;
            }

            lock.lock();
            try {
                boolean success;
                if (preparedTx.isDebit) {
                    success = accountManager.executeDebit(preparedTx.accountId, preparedTx.amount);
                } else {
                    accountManager.executeCredit(preparedTx.accountId, preparedTx.amount);
                    success = true;
                }

                if (success) {
                    logger.info("2PC_COMMIT_SUCCESS: tx_id={}, account={}, amount={}, isDebit={}",
                            request.getTransactionId(), preparedTx.accountId, preparedTx.amount, preparedTx.isDebit);
                } else {
                    logger.error("2PC_COMMIT_FAILED: tx_id={}, Failed to execute", request.getTransactionId());
                }

                // Clean up prepared transaction
                preparedTransactions.remove(request.getTransactionId());

                responseObserver.onNext(CommitResponse.newBuilder()
                        .setSuccess(success)
                        .build());
                responseObserver.onCompleted();

            } finally {
                lock.unlock();
            }

        } catch (Exception e) {
            logger.error("2PC_COMMIT_ERROR: tx_id={}, error={}", request.getTransactionId(), e.getMessage(), e);
            responseObserver.onNext(CommitResponse.newBuilder()
                    .setSuccess(false)
                    .build());
            responseObserver.onCompleted();
        }
    }

    @Override
    public void abortTransfer(AbortRequest request,
                             StreamObserver<AbortResponse> responseObserver) {
        logger.info("2PC_ABORT_REQUEST: tx_id={}", request.getTransactionId());

        try {
            // Remove prepared transaction
            PreparedTransaction removed = preparedTransactions.remove(request.getTransactionId());

            if (removed != null) {
                logger.info("2PC_ABORT_SUCCESS: tx_id={}, account={}", request.getTransactionId(), removed.accountId);
            } else {
                logger.warn("2PC_ABORT: No prepared transaction found for tx_id={}", request.getTransactionId());
            }

            responseObserver.onNext(AbortResponse.newBuilder()
                    .setSuccess(true)
                    .build());
            responseObserver.onCompleted();

        } catch (Exception e) {
            logger.error("2PC_ABORT_ERROR: tx_id={}, error={}", request.getTransactionId(), e.getMessage(), e);
            responseObserver.onNext(AbortResponse.newBuilder()
                    .setSuccess(false)
                    .build());
            responseObserver.onCompleted();
        }
    }
}
