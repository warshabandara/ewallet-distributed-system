package com.ewallet.server;

import com.ewallet.consensus.RaftNode;
import com.ewallet.grpc.*;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * gRPC service implementation for Raft consensus operations.
 */
public class ReplicationServiceImpl extends ReplicationServiceGrpc.ReplicationServiceImplBase {
    private static final Logger logger = LoggerFactory.getLogger(ReplicationServiceImpl.class);

    private final RaftNode raftNode;

    public ReplicationServiceImpl(RaftNode raftNode) {
        this.raftNode = raftNode;
    }

    @Override
    public void appendEntries(AppendEntriesRequest request,
                             StreamObserver<AppendEntriesResponse> responseObserver) {
        logger.debug("APPEND_ENTRIES_REQUEST: leader={}, term={}, entries={}",
                request.getLeaderId(), request.getTerm(), request.getEntriesCount());

        try {
            AppendEntriesResponse response = raftNode.handleAppendEntries(request);
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (Exception e) {
            logger.error("APPEND_ENTRIES_ERROR: {}", e.getMessage(), e);
            responseObserver.onNext(AppendEntriesResponse.newBuilder()
                    .setTerm(raftNode.getCurrentTerm())
                    .setSuccess(false)
                    .build());
            responseObserver.onCompleted();
        }
    }

    @Override
    public void requestVote(VoteRequest request,
                           StreamObserver<VoteResponse> responseObserver) {
        logger.debug("REQUEST_VOTE: candidate={}, term={}", request.getCandidateId(), request.getTerm());

        try {
            VoteResponse response = raftNode.handleRequestVote(request);
            responseObserver.onNext(response);
            responseObserver.onCompleted();

        } catch (Exception e) {
            logger.error("REQUEST_VOTE_ERROR: {}", e.getMessage(), e);
            responseObserver.onNext(VoteResponse.newBuilder()
                    .setTerm(raftNode.getCurrentTerm())
                    .setVoteGranted(false)
                    .build());
            responseObserver.onCompleted();
        }
    }

    @Override
    public void installSnapshot(SnapshotRequest request,
                               StreamObserver<SnapshotResponse> responseObserver) {
        logger.info("INSTALL_SNAPSHOT_REQUEST: leader={}, term={}", request.getLeaderId(), request.getTerm());

        // Simplified: just acknowledge
        responseObserver.onNext(SnapshotResponse.newBuilder()
                .setTerm(raftNode.getCurrentTerm())
                .setSuccess(true)
                .build());
        responseObserver.onCompleted();
    }
}
