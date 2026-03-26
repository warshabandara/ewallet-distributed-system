package com.ewallet.transaction;

import com.ewallet.account.AccountManager;
import com.ewallet.grpc.*;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Implements Two-Phase Commit protocol for cross-partition transfers.
 */
public class TwoPhaseCommitCoordinator {
    private static final Logger logger = LoggerFactory.getLogger(TwoPhaseCommitCoordinator.class);
    private static final long TIMEOUT_MS = 5000;

    private final AccountManager accountManager;
    private final int localPartitionId;
    private final Map<Integer, String> partitionHosts;
    private final Map<Integer, TransactionCoordinatorGrpc.TransactionCoordinatorBlockingStub> coordinatorStubs;
    private final ConcurrentHashMap<String, TransactionState> transactionStates;

    private static class TransactionState {
        boolean prepared;
        long timestamp;
    }

    public TwoPhaseCommitCoordinator(AccountManager accountManager, int localPartitionId, Map<Integer, String> partitionHosts) {
        this.accountManager = accountManager;
        this.localPartitionId = localPartitionId;
        this.partitionHosts = partitionHosts;
        this.coordinatorStubs = new HashMap<>();
        this.transactionStates = new ConcurrentHashMap<>();
        
        initializeStubs();
    }

    private void initializeStubs() {
        for (Map.Entry<Integer, String> entry : partitionHosts.entrySet()) {
            int partitionId = entry.getKey();
            if (partitionId != localPartitionId) {
                String host = entry.getValue();
                String[] parts = host.split(":");

                ManagedChannel channel = Grpc.newChannelBuilder(
                        "127.0.0.1:" + parts[1], InsecureChannelCredentials.create())
                        .build();

                TransactionCoordinatorGrpc.TransactionCoordinatorBlockingStub stub =
                        TransactionCoordinatorGrpc.newBlockingStub(channel)
                                .withDeadlineAfter(TIMEOUT_MS, TimeUnit.MILLISECONDS);

                coordinatorStubs.put(partitionId, stub);
                logger.info("Initialized coordinator stub for partition {} at {}", partitionId, host);
            }
        }
    }

    /**
     * Execute cross-partition transfer using 2PC.
     */
    public boolean executeCrossPartitionTransfer(String transactionId, String fromAccountId,
                                                   String toAccountId, long amount,
                                                   int sourcePartition, int destPartition) {
        logger.info("2PC_START: tx_id={}, from={}, to={}, amount={}, src_partition={}, dest_partition={}",
                transactionId, fromAccountId, toAccountId, amount, sourcePartition, destPartition);

        long startTime = System.currentTimeMillis();

        try {
            // Phase 1: Prepare
            boolean prepareSuccess = preparePhase(transactionId, fromAccountId, toAccountId, amount,
                    sourcePartition, destPartition);

            if (!prepareSuccess) {
                logger.warn("2PC_PREPARE_FAILED: tx_id={}, aborting", transactionId);
                abortPhase(transactionId, sourcePartition, destPartition);
                return false;
            }

            // Phase 2: Commit
            boolean commitSuccess = commitPhase(transactionId, fromAccountId, toAccountId, amount,
                    sourcePartition, destPartition);

            long duration = System.currentTimeMillis() - startTime;

            if (commitSuccess) {
                logger.info("2PC_COMMIT_SUCCESS: tx_id={}, duration_ms={}", transactionId, duration);
            } else {
                logger.error("2PC_COMMIT_FAILED: tx_id={}, duration_ms={}", transactionId, duration);
            }

            return commitSuccess;

        } catch (Exception e) {
            logger.error("2PC_EXCEPTION: tx_id={}, error={}", transactionId, e.getMessage(), e);
            abortPhase(transactionId, sourcePartition, destPartition);
            return false;
        }
    }

    /**
     * Phase 1: Prepare both partitions.
     */
    private boolean preparePhase(String transactionId, String fromAccountId, String toAccountId,
                                  long amount, int sourcePartition, int destPartition) {
        logger.info("2PC_PREPARE_PHASE: tx_id={}", transactionId);

        // Prepare source (debit)
        boolean sourceReady = false;
        if (sourcePartition == localPartitionId) {
            sourceReady = prepareLocal(transactionId, fromAccountId, amount, true);
        } else {
            sourceReady = prepareRemote(transactionId, fromAccountId, amount, true, sourcePartition);
        }

        if (!sourceReady) {
            logger.warn("2PC_PREPARE: Source partition {} not ready for tx_id={}", sourcePartition, transactionId);
            return false;
        }

        // Prepare destination (credit)
        boolean destReady = false;
        if (destPartition == localPartitionId) {
            destReady = prepareLocal(transactionId, toAccountId, amount, false);
        } else {
            destReady = prepareRemote(transactionId, toAccountId, amount, false, destPartition);
        }

        if (!destReady) {
            logger.warn("2PC_PREPARE: Destination partition {} not ready for tx_id={}", destPartition, transactionId);
            return false;
        }

        logger.info("2PC_PREPARE_SUCCESS: tx_id={}", transactionId);
        return true;
    }

    /**
     * Prepare local partition.
     */
    private boolean prepareLocal(String transactionId, String accountId, long amount, boolean isDebit) {
        boolean canProceed = accountManager.prepareTransaction(accountId, amount, isDebit);
        
        if (canProceed) {
            TransactionState state = new TransactionState();
            state.prepared = true;
            state.timestamp = System.currentTimeMillis();
            transactionStates.put(transactionId, state);
        }
        
        return canProceed;
    }

    /**
     * Prepare remote partition via gRPC.
     */
    private boolean prepareRemote(String transactionId, String accountId, long amount,
                                   boolean isDebit, int partitionId) {
        try {
            TransactionCoordinatorGrpc.TransactionCoordinatorBlockingStub stub = coordinatorStubs.get(partitionId);
            if (stub == null) {
                logger.error("No stub available for partition {}", partitionId);
                return false;
            }

            PrepareRequest request = PrepareRequest.newBuilder()
                    .setTransactionId(transactionId)
                    .setAccountId(accountId)
                    .setAmount(amount)
                    .setIsDebit(isDebit)
                    .build();

            PrepareResponse response = stub.prepareTransfer(request);
            return response.getVoteCommit();

        } catch (StatusRuntimeException e) {
            logger.error("2PC_PREPARE_REMOTE_FAILED: partition={}, error={}", partitionId, e.getMessage());
            return false;
        }
    }

    /**
     * Phase 2: Commit both partitions.
     */
    private boolean commitPhase(String transactionId, String fromAccountId, String toAccountId,
                                 long amount, int sourcePartition, int destPartition) {
        logger.info("2PC_COMMIT_PHASE: tx_id={}", transactionId);

        // Commit source (debit)
        boolean sourceCommitted = false;
        if (sourcePartition == localPartitionId) {
            sourceCommitted = commitLocal(transactionId, fromAccountId, amount, true);
        } else {
            sourceCommitted = commitRemote(transactionId, sourcePartition);
        }

        // Commit destination (credit)
        boolean destCommitted = false;
        if (destPartition == localPartitionId) {
            destCommitted = commitLocal(transactionId, toAccountId, amount, false);
        } else {
            destCommitted = commitRemote(transactionId, destPartition);
        }

        return sourceCommitted && destCommitted;
    }

    /**
     * Commit local partition.
     */
    private boolean commitLocal(String transactionId, String accountId, long amount, boolean isDebit) {
        ReentrantLock lock = accountManager.getAccountLock(accountId);
        if (lock == null) {
            return false;
        }

        lock.lock();
        try {
            boolean success;
            if (isDebit) {
                success = accountManager.executeDebit(accountId, amount);
            } else {
                accountManager.executeCredit(accountId, amount);
                success = true;
            }

            transactionStates.remove(transactionId);
            return success;

        } finally {
            lock.unlock();
        }
    }

    /**
     * Commit remote partition via gRPC.
     */
    private boolean commitRemote(String transactionId, int partitionId) {
        try {
            TransactionCoordinatorGrpc.TransactionCoordinatorBlockingStub stub = coordinatorStubs.get(partitionId);
            if (stub == null) {
                return false;
            }

            CommitRequest request = CommitRequest.newBuilder()
                    .setTransactionId(transactionId)
                    .build();

            CommitResponse response = stub.commitTransfer(request);
            return response.getSuccess();

        } catch (StatusRuntimeException e) {
            logger.error("2PC_COMMIT_REMOTE_FAILED: partition={}, error={}", partitionId, e.getMessage());
            return false;
        }
    }

    /**
     * Abort transaction.
     */
    private void abortPhase(String transactionId, int sourcePartition, int destPartition) {
        logger.info("2PC_ABORT: tx_id={}", transactionId);

        if (sourcePartition == localPartitionId) {
            transactionStates.remove(transactionId);
        } else {
            abortRemote(transactionId, sourcePartition);
        }

        if (destPartition == localPartitionId) {
            transactionStates.remove(transactionId);
        } else {
            abortRemote(transactionId, destPartition);
        }
    }

    /**
     * Abort remote partition via gRPC.
     */
    private void abortRemote(String transactionId, int partitionId) {
        try {
            TransactionCoordinatorGrpc.TransactionCoordinatorBlockingStub stub = coordinatorStubs.get(partitionId);
            if (stub != null) {
                AbortRequest request = AbortRequest.newBuilder()
                        .setTransactionId(transactionId)
                        .build();
                stub.abortTransfer(request);
            }
        } catch (StatusRuntimeException e) {
            logger.warn("2PC_ABORT_REMOTE_FAILED: partition={}, error={}", partitionId, e.getMessage());
        }
    }

    public void shutdown() {
        coordinatorStubs.clear();
    }
}
