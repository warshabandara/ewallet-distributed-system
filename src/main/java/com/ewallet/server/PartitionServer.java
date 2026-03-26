package com.ewallet.server;

import com.ewallet.account.AccountManager;
import com.ewallet.consensus.RaftNode;
import com.ewallet.transaction.TwoPhaseCommitCoordinator;
import com.ewallet.util.Config;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Partition server - runs gRPC services for one partition replica.
 */
public class PartitionServer {
    private static final Logger logger = LoggerFactory.getLogger(PartitionServer.class);

    private final int port;
    private final int partitionId;
    private final Server server;
    private final RaftNode raftNode;

    public PartitionServer(int port, int partitionId, String nodeId,
                          List<String> peers, Map<Integer, String> partitionHosts) {
        this.port = port;
        this.partitionId = partitionId;

        AccountManager accountManager = new AccountManager(partitionId);
        this.raftNode = new RaftNode(nodeId, partitionId, peers);
        TwoPhaseCommitCoordinator twoPC = new TwoPhaseCommitCoordinator(accountManager, partitionId, partitionHosts);

        this.server = Grpc.newServerBuilderForPort(port, InsecureServerCredentials.create())
                .addService(new EWalletServiceImpl(accountManager, twoPC, raftNode, partitionId))
                .addService(new TransactionCoordinatorImpl(accountManager))
                .addService(new ReplicationServiceImpl(raftNode))
                .build();
    }

    public void start() throws IOException {
        server.start();
        raftNode.start();
        logger.info("Server started - partition={}, port={}, state={}", partitionId, port, raftNode.getState());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                stop();
            } catch (InterruptedException e) {
                logger.error("Shutdown error", e);
            }
        }));
    }

    public void stop() throws InterruptedException {
        if (server != null) {
            server.shutdown().awaitTermination(30, TimeUnit.SECONDS);
        }
        if (raftNode != null) {
            raftNode.shutdown();
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: PartitionServer <port> <partition_id>");
            System.exit(1);
        }

        try {
            int port = Integer.parseInt(args[0]);
            int partitionId = Integer.parseInt(args[1]);
            String nodeId = "node-" + port;

            Config config = new Config();
            List<String> peers = config.getPeerAddresses(partitionId, port);
            Map<Integer, String> partitionHosts = config.getPartitionHosts();

            PartitionServer server = new PartitionServer(port, partitionId, nodeId, peers, partitionHosts);
            server.start();
            server.blockUntilShutdown();
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
    }
}
