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
 * Combined E-Wallet client for testing.
 * Use ClerkClient or WalletClient for role-based access.
 */
public class EWalletClient {
    private final Map<Integer, List<EWalletServiceGrpc.EWalletServiceBlockingStub>> stubs = new HashMap<>();
    private final Config config = new Config();

    public EWalletClient() {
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
                // Try next
            }
        }
        return CreateAccountResponse.newBuilder().setSuccess(false).setMessage("Unavailable").build();
    }

    public BalanceResponse getBalance(String accountId) {
        int partition = Config.extractPartitionId(accountId);
        if (partition == -1) {
            return BalanceResponse.newBuilder().setSuccess(false).setMessage("Invalid ID").build();
        }

        BalanceRequest req = BalanceRequest.newBuilder().setAccountId(accountId).build();
        for (var stub : stubs.get(partition)) {
            try {
                return stub.getBalance(req);
            } catch (StatusRuntimeException e) {
                // Try next
            }
        }
        return BalanceResponse.newBuilder().setSuccess(false).setMessage("Unavailable").build();
    }

    public TransferResponse transferFunds(String from, String to, long amount) {
        int partition = Config.extractPartitionId(from);
        if (partition == -1) {
            return TransferResponse.newBuilder().setSuccess(false).setMessage("Invalid ID").build();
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
                // Try next
            }
        }
        return TransferResponse.newBuilder().setSuccess(false).setMessage("Unavailable").build();
    }

    public AccountInfoResponse getAccountInfo(String accountId) {
        int partition = Config.extractPartitionId(accountId);
        if (partition == -1) {
            return AccountInfoResponse.newBuilder().setSuccess(false).setMessage("Invalid ID").build();
        }

        AccountInfoRequest req = AccountInfoRequest.newBuilder().setAccountId(accountId).build();
        for (var stub : stubs.get(partition)) {
            try {
                return stub.getAccountInfo(req);
            } catch (StatusRuntimeException e) {
                // Try next
            }
        }
        return AccountInfoResponse.newBuilder().setSuccess(false).setMessage("Unavailable").build();
    }

    public static void main(String[] args) {
        EWalletClient client = new EWalletClient();
        Scanner scanner = new Scanner(System.in);

        System.out.println("=== E-Wallet Client ===");
        System.out.println("Commands: create, balance, transfer, info, quit");

        while (true) {
            System.out.print("> ");
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) continue;

            String[] parts = line.split("\\s+");
            String cmd = parts[0].toLowerCase();

            try {
                switch (cmd) {
                    case "create":
                        if (parts.length >= 4) {
                            var r = client.createAccount(parts[1], Long.parseLong(parts[2]), Integer.parseInt(parts[3]));
                            System.out.println(r.getSuccess() ? "Created: " + r.getAccountId() : "Failed: " + r.getMessage());
                        }
                        break;
                    case "balance":
                        if (parts.length >= 2) {
                            var r = client.getBalance(parts[1]);
                            System.out.println(r.getSuccess() ? "Balance: " + r.getBalance() : "Failed: " + r.getMessage());
                        }
                        break;
                    case "transfer":
                        if (parts.length >= 4) {
                            var r = client.transferFunds(parts[1], parts[2], Long.parseLong(parts[3]));
                            System.out.println(r.getSuccess() ? "OK: " + r.getTransactionId() : "Failed: " + r.getMessage());
                        }
                        break;
                    case "info":
                        if (parts.length >= 2) {
                            var r = client.getAccountInfo(parts[1]);
                            if (r.getSuccess()) {
                                var a = r.getAccount();
                                System.out.println(a.getAccountId() + " | " + a.getCustomerName() + " | " + a.getBalance());
                            } else {
                                System.out.println("Failed: " + r.getMessage());
                            }
                        }
                        break;
                    case "quit":
                        return;
                    default:
                        System.out.println("Unknown command");
                }
            } catch (Exception e) {
                System.out.println("Error: " + e.getMessage());
            }
        }
    }
}
