package com.ewallet.consensus;

import com.ewallet.grpc.*;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Raft consensus for leader election.
 */
public class RaftNode {
    private static final Logger logger = LoggerFactory.getLogger(RaftNode.class);

    public enum NodeState { FOLLOWER, CANDIDATE, LEADER }

    private final String nodeId;
    private final int partitionId;
    private final List<String> peers;
    private final Map<String, ReplicationServiceGrpc.ReplicationServiceBlockingStub> peerStubs = new ConcurrentHashMap<>();

    private volatile NodeState state = NodeState.FOLLOWER;
    private final AtomicLong currentTerm = new AtomicLong(0);
    private volatile String votedFor = null;
    private volatile String currentLeader = null;

    private final List<LogEntry> log = new CopyOnWriteArrayList<>();
    private volatile long commitIndex = 0;

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;
    private final Random random = new Random();

    public RaftNode(String nodeId, int partitionId, List<String> peers) {
        this.nodeId = nodeId;
        this.partitionId = partitionId;
        this.peers = peers;
        initPeers();
    }

    private void initPeers() {
        for (String addr : peers) {
            String[] parts = addr.split(":");
            ManagedChannel channel = Grpc.newChannelBuilder(
                    "127.0.0.1:" + parts[1], InsecureChannelCredentials.create())
                    .build();
            peerStubs.put(addr, ReplicationServiceGrpc.newBlockingStub(channel));
        }
    }

    private ReplicationServiceGrpc.ReplicationServiceBlockingStub getStubWithDeadline(
            ReplicationServiceGrpc.ReplicationServiceBlockingStub stub) {
        return stub.withDeadlineAfter(500, TimeUnit.MILLISECONDS);
    }

    public void start() {
        logger.info("Raft starting: node={}, partition={}", nodeId, partitionId);
        resetElectionTimer();
    }

    private void resetElectionTimer() {
        if (electionTimer != null) electionTimer.cancel(false);
        long timeout = 300 + random.nextInt(200);
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
    }

    private void startElection() {
        state = NodeState.CANDIDATE;
        currentTerm.incrementAndGet();
        votedFor = nodeId;
        long term = currentTerm.get();

        logger.info("Election started: node={}, term={}", nodeId, term);

        int votes = 1; // Vote for self
        int needed = (peers.size() + 1) / 2 + 1;

        for (var entry : peerStubs.entrySet()) {
            try {
                VoteRequest req = VoteRequest.newBuilder()
                        .setTerm(term)
                        .setCandidateId(nodeId)
                        .setLastLogIndex(log.size())
                        .setLastLogTerm(log.isEmpty() ? 0 : log.get(log.size() - 1).getTerm())
                        .build();

                VoteResponse resp = getStubWithDeadline(entry.getValue()).requestVote(req);
                if (resp.getVoteGranted()) {
                    votes++;
                    logger.info("Vote received from {}", entry.getKey());
                }
            } catch (StatusRuntimeException e) {
                logger.debug("Peer {} unavailable: {}", entry.getKey(), e.getStatus());
            }
        }

        if (votes >= needed && state == NodeState.CANDIDATE) {
            becomeLeader();
        } else {
            state = NodeState.FOLLOWER;
            resetElectionTimer();
        }
    }

    private void becomeLeader() {
        state = NodeState.LEADER;
        currentLeader = nodeId;
        logger.info("Became leader: node={}, term={}", nodeId, currentTerm.get());

        if (heartbeatTimer != null) heartbeatTimer.cancel(false);
        heartbeatTimer = scheduler.scheduleAtFixedRate(this::sendHeartbeats, 0, 150, TimeUnit.MILLISECONDS);
    }

    private void sendHeartbeats() {
        if (state != NodeState.LEADER) {
            if (heartbeatTimer != null) heartbeatTimer.cancel(false);
            return;
        }

        long term = currentTerm.get();
        for (var entry : peerStubs.entrySet()) {
            try {
                AppendEntriesRequest req = AppendEntriesRequest.newBuilder()
                        .setTerm(term)
                        .setLeaderId(nodeId)
                        .setPrevLogIndex(log.size())
                        .setPrevLogTerm(log.isEmpty() ? 0 : log.get(log.size() - 1).getTerm())
                        .setLeaderCommit(commitIndex)
                        .build();

                AppendEntriesResponse resp = getStubWithDeadline(entry.getValue()).appendEntries(req);
                if (resp.getTerm() > term) {
                    stepDown(resp.getTerm());
                    return;
                }
            } catch (StatusRuntimeException e) {
                // Peer unavailable
            }
        }
    }

    private void stepDown(long newTerm) {
        logger.info("Stepping down: node={}, newTerm={}", nodeId, newTerm);
        currentTerm.set(newTerm);
        state = NodeState.FOLLOWER;
        votedFor = null;
        currentLeader = null;
        if (heartbeatTimer != null) heartbeatTimer.cancel(false);
        resetElectionTimer();
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest req) {
        long term = currentTerm.get();

        if (req.getTerm() < term) {
            return AppendEntriesResponse.newBuilder().setTerm(term).setSuccess(false).build();
        }

        if (req.getTerm() > term) {
            currentTerm.set(req.getTerm());
            state = NodeState.FOLLOWER;
            votedFor = null;
        }

        resetElectionTimer();
        currentLeader = req.getLeaderId();

        return AppendEntriesResponse.newBuilder()
                .setTerm(currentTerm.get())
                .setSuccess(true)
                .setMatchIndex(log.size())
                .build();
    }

    public VoteResponse handleRequestVote(VoteRequest req) {
        long term = currentTerm.get();

        if (req.getTerm() < term) {
            return VoteResponse.newBuilder().setTerm(term).setVoteGranted(false).build();
        }

        if (req.getTerm() > term) {
            currentTerm.set(req.getTerm());
            state = NodeState.FOLLOWER;
            votedFor = null;
        }

        boolean grant = votedFor == null || votedFor.equals(req.getCandidateId());
        if (grant) {
            votedFor = req.getCandidateId();
            resetElectionTimer();
        }

        return VoteResponse.newBuilder()
                .setTerm(currentTerm.get())
                .setVoteGranted(grant)
                .build();
    }

    public boolean isLeader() {
        return state == NodeState.LEADER;
    }

    public NodeState getState() {
        return state;
    }

    public String getCurrentLeader() {
        return currentLeader;
    }

    public long getCurrentTerm() {
        return currentTerm.get();
    }

    public void shutdown() {
        if (electionTimer != null) electionTimer.cancel(true);
        if (heartbeatTimer != null) heartbeatTimer.cancel(true);
        scheduler.shutdown();
    }
}
