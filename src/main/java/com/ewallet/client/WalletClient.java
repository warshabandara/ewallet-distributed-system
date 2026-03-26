package com.ewallet.client;

import com.ewallet.grpc.*;
import com.ewallet.util.Config;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Wallet Client - can check balances and transfer funds.
 * Clients cannot create accounts.
 */
public class WalletClient {
    private final Map<Integer, List<EWalletServiceGrpc.EWalletServiceBlockingStub>> stubs = new HashMap<>();
    private final Config config = new Config();

    public WalletClient() {
        // Connect to all partition replicas
        for (int partitionId : config.getAllPartitionIds()) {
            List<EWalletServiceGrpc.EWalletServiceBlockingStub> partitionStubs = new ArrayList<>();
            for (String address : config.getReplicaAddresses(partitionId)) {
                String[] parts = address.split(":");
                ManagedChannel channel = Grpc.newChannelBuilder(
                        "127.0.0.1:" + parts[1], InsecureChannelCredentials.create())
                        .build();
                partitionStubs.add(EWalletServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(60, TimeUnit.SECONDS));
            }
            stubs.put(partitionId, partitionStubs);
        }
    }

    /**
     * Get account balance.
     */
    public BalanceResponse getBalance(String accountId) {
        int partition = Config.extractPartitionId(accountId);
        if (partition == -1) {
            return BalanceResponse.newBuilder()
                    .setSuccess(false)
                    .setMessage("Invalid account ID")
                    .build();
        }

        BalanceRequest req = BalanceRequest.newBuilder()
                .setAccountId(accountId)
                .build();

        for (var stub : stubs.get(partition)) {
            try {
                return stub.getBalance(req);
            } catch (StatusRuntimeException e) {
                // Try next replica
            }
        }
        return BalanceResponse.newBuilder()
                .setSuccess(false)
                .setMessage("All replicas unavailable")
                .build();
    }

    /**
     * Transfer funds between accounts.
     */
    public TransferResponse transfer(String from, String to, long amount) {
        int partition = Config.extractPartitionId(from);
        if (partition == -1) {
            return TransferResponse.newBuilder()
                    .setSuccess(false)
                    .setMessage("Invalid source account ID")
                    .build();
        }

        String txId = UUID.randomUUID().toString();
        TransferRequest req = TransferRequest.newBuilder()
                .setFromAccountId(from)
                .setToAccountId(to)
                .setAmount(amount)
                .setTransactionId(txId)
                .setTimestamp(System.currentTimeMillis())
                .build();

        for (var stub : stubs.get(partition)) {
            try {
                return stub.transferFunds(req);
            } catch (StatusRuntimeException e) {
                // Try next replica
            }
        }
        return TransferResponse.newBuilder()
                .setSuccess(false)
                .setTransactionId(txId)
                .setMessage("All replicas unavailable")
                .build();
    }

    public static void main(String[] args) {
        WalletClient client = new WalletClient();
        Scanner scanner = new Scanner(System.in);

        System.out.println("=== Client Terminal ===");
        System.out.println("Commands: balance <id>, transfer <from> <to> <amount>, quit");

        while (true) {
            System.out.print("client> ");
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) continue;

            String[] parts = line.split("\\s+");
            String cmd = parts[0].toLowerCase();

            try {
                if (cmd.equals("balance") && parts.length >= 2) {
                    var resp = client.getBalance(parts[1]);
                    System.out.println(resp.getSuccess() ? "Balance: " + resp.getBalance() : "Failed: " + resp.getMessage());
                } else if (cmd.equals("transfer") && parts.length >= 4) {
                    var resp = client.transfer(parts[1], parts[2], Long.parseLong(parts[3]));
                    System.out.println(resp.getSuccess() ?
                        "Transfer OK, TxID: " + resp.getTransactionId() :
                        "Failed: " + resp.getMessage());
                } else if (cmd.equals("quit")) {
                    break;
                } else {
                    System.out.println("Unknown command");
                }
            } catch (Exception e) {
                System.out.println("Error: " + e.getMessage());
            }
        }
    }
}
