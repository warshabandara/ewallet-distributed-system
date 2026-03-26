package com.ewallet.util;

import java.util.*;

/**
 * Configuration utility for partition and replica settings.
 * In production, this would load from a configuration file.
 */
public class Config {

    // Default configuration for 2 partitions with 3 replicas each
    private static final Map<Integer, List<Integer>> PARTITION_PORTS = new HashMap<>();
    private static final Map<Integer, String> PARTITION_LEADER_HOSTS = new HashMap<>();

    static {
        // Partition 1: ports 50051, 50052, 50053
        PARTITION_PORTS.put(1, Arrays.asList(50051, 50052, 50053));
        PARTITION_LEADER_HOSTS.put(1, "localhost:50051");

        // Partition 2: ports 50054, 50055, 50056
        PARTITION_PORTS.put(2, Arrays.asList(50054, 50055, 50056));
        PARTITION_LEADER_HOSTS.put(2, "localhost:50055");
    }

    /**
     * Get peer addresses for a given partition and current port.
     * Returns addresses of other replicas in the same partition.
     */
    public List<String> getPeerAddresses(int partitionId, int currentPort) {
        List<String> peers = new ArrayList<>();
        List<Integer> ports = PARTITION_PORTS.get(partitionId);

        if (ports != null) {
            for (int port : ports) {
                if (port != currentPort) {
                    peers.add("localhost:" + port);
                }
            }
        }

        return peers;
    }

    /**
     * Get all replica addresses for a partition.
     */
    public List<String> getReplicaAddresses(int partitionId) {
        List<String> replicas = new ArrayList<>();
        List<Integer> ports = PARTITION_PORTS.get(partitionId);

        if (ports != null) {
            for (int port : ports) {
                replicas.add("localhost:" + port);
            }
        }

        return replicas;
    }

    /**
     * Get partition hosts mapping (partition ID -> leader address).
     * Used for cross-partition communication.
     */
    public Map<Integer, String> getPartitionHosts() {
        return new HashMap<>(PARTITION_LEADER_HOSTS);
    }

    /**
     * Get the number of partitions.
     */
    public int getPartitionCount() {
        return PARTITION_PORTS.size();
    }

    /**
     * Extract partition ID from account ID.
     */
    public static int extractPartitionId(String accountId) {
        try {
            String[] parts = accountId.split("-");
            return Integer.parseInt(parts[0].substring(1));
        } catch (Exception e) {
            return -1;
        }
    }

    /**
     * Get all partition IDs.
     */
    public Set<Integer> getAllPartitionIds() {
        return PARTITION_PORTS.keySet();
    }

    /**
     * Check if a port belongs to a partition.
     */
    public boolean isPortInPartition(int port, int partitionId) {
        List<Integer> ports = PARTITION_PORTS.get(partitionId);
        return ports != null && ports.contains(port);
    }

    /**
     * Get partition ID for a given port.
     */
    public int getPartitionIdForPort(int port) {
        for (Map.Entry<Integer, List<Integer>> entry : PARTITION_PORTS.entrySet()) {
            if (entry.getValue().contains(port)) {
                return entry.getKey();
            }
        }
        return -1;
    }
}
