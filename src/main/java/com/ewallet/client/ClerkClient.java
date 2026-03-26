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
 * Clerk Client - can create accounts and check balances.
 * Clerks cannot transfer funds.
 */
public class ClerkClient {
    private final Map<Integer, List<EWalletServiceGrpc.EWalletServiceBlockingStub>> stubs = new HashMap<>();
    private final Config config = new Config();

    public ClerkClient() {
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
     * Create a new account.
     */
    public CreateAccountResponse createAccount(String name, long balance, int partition) {
        CreateAccountRequest req = CreateAccountRequest.newBuilder()
                .setCustomerName(name)
                .setInitialBalance(balance)
                .setPreferredPartition(partition)
                .build();

        for (var stub : stubs.get(partition)) {
            try {
                return stub.createAccount(req);
            } catch (StatusRuntimeException e) {
                // Try next replica
            }
        }
        return CreateAccountResponse.newBuilder()
                .setSuccess(false)
                .setMessage("All replicas unavailable")
                .build();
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
     * Get account info.
     */
    public AccountInfoResponse getAccountInfo(String accountId) {
        int partition = Config.extractPartitionId(accountId);
        if (partition == -1) {
            return AccountInfoResponse.newBuilder()
                    .setSuccess(false)
                    .setMessage("Invalid account ID")
                    .build();
        }

        AccountInfoRequest req = AccountInfoRequest.newBuilder()
                .setAccountId(accountId)
                .build();

        for (var stub : stubs.get(partition)) {
            try {
                return stub.getAccountInfo(req);
            } catch (StatusRuntimeException e) {
                // Try next replica
            }
        }
        return AccountInfoResponse.newBuilder()
                .setSuccess(false)
                .setMessage("All replicas unavailable")
                .build();
    }

    public static void main(String[] args) {
        ClerkClient clerk = new ClerkClient();
        Scanner scanner = new Scanner(System.in);

        System.out.println("=== Clerk Terminal ===");
        System.out.println("Commands: create <name> <balance> <partition>, balance <id>, info <id>, quit");

        while (true) {
            System.out.print("clerk> ");
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) continue;

            String[] parts = line.split("\\s+");
            String cmd = parts[0].toLowerCase();

            try {
                if (cmd.equals("create") && parts.length >= 4) {
                    var resp = clerk.createAccount(parts[1], Long.parseLong(parts[2]), Integer.parseInt(parts[3]));
                    System.out.println(resp.getSuccess() ? "Created: " + resp.getAccountId() : "Failed: " + resp.getMessage());
                } else if (cmd.equals("balance") && parts.length >= 2) {
                    var resp = clerk.getBalance(parts[1]);
                    System.out.println(resp.getSuccess() ? "Balance: " + resp.getBalance() : "Failed: " + resp.getMessage());
                } else if (cmd.equals("info") && parts.length >= 2) {
                    var resp = clerk.getAccountInfo(parts[1]);
                    if (resp.getSuccess()) {
                        var acc = resp.getAccount();
                        System.out.println("Account: " + acc.getAccountId() + ", Name: " + acc.getCustomerName() +
                                         ", Balance: " + acc.getBalance() + ", Partition: " + acc.getPartitionId());
                    } else {
                        System.out.println("Failed: " + resp.getMessage());
                    }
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
