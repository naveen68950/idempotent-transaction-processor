package com.mphasis.fde.txprocessor.ordering;

import com.mphasis.fde.txprocessor.domain.TransactionRequest;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;

@Component
public class SequenceOrderingManager {

    public enum OrderingDecision {
        PROCESS_NOW,
        BUFFERED,
        SEQUENCE_CONFLICT
    }

    public record SequenceSnapshot(
            int expectedSequence,
            List<Integer> missingSequences,
            List<String> pendingBufferedTransactionIds
    ) {

        public SequenceSnapshot {
            missingSequences = missingSequences == null ? List.of() : List.copyOf(missingSequences);
            pendingBufferedTransactionIds = pendingBufferedTransactionIds == null
                    ? List.of()
                    : List.copyOf(pendingBufferedTransactionIds);
        }
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final TreeMap<Integer, TransactionRequest> buffer = new TreeMap<>();
    private final Set<Integer> resolvedSequences = new HashSet<>();
    private int expectedSequence = 1;

    /**
     * Evaluates whether a valid request can execute immediately, must be buffered
     * for future ordered execution, or conflicts with an already-buffered distinct
     * transaction occupying the same future sequence number.
     */
    public OrderingDecision shouldProcessNowOrBuffer(TransactionRequest request) {
        lock.lock();
        try {
            int seq = request.sequenceNumber();
            if (seq > expectedSequence) {
                TransactionRequest existing = buffer.putIfAbsent(seq, request);
                if (existing != null) {
                    return OrderingDecision.SEQUENCE_CONFLICT;
                }
                // A legitimate future transaction supersedes any earlier validation-failure marker at this sequence
                resolvedSequences.remove(seq);
                return OrderingDecision.BUFFERED;
            }
            return OrderingDecision.PROCESS_NOW;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks a sequence as terminally resolved (PROCESSED or terminal FAILED),
     * advances the expected watermark past any contiguous resolved sequences,
     * and pops the next ready buffered request if unblocked.
     */
    public TransactionRequest markResolvedAndPopNextReady(int sequenceNumber) {
        lock.lock();
        try {
            resolvedSequences.add(sequenceNumber);
            advanceWatermark();
            return buffer.remove(expectedSequence);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Safely resolves a sequence number after a validation failure without stranding
     * a valid transaction that is already buffered at the same sequence number.
     */
    public TransactionRequest markValidationFailureResolvedAndPopNextReady(int sequenceNumber) {
        lock.lock();
        try {
            if (buffer.containsKey(sequenceNumber)) {
                return null;
            }
            resolvedSequences.add(sequenceNumber);
            advanceWatermark();
            return buffer.remove(expectedSequence);
        } finally {
            lock.unlock();
        }
    }

    private void advanceWatermark() {
        while (resolvedSequences.contains(expectedSequence)) {
            expectedSequence++;
        }
    }

    /**
     * Captures expectedSequence, missingSequences, and pendingBufferedTransactionIds
     * atomically under a single lock acquisition.
     */
    public SequenceSnapshot getSnapshot() {
        lock.lock();
        try {
            return new SequenceSnapshot(
                    expectedSequence,
                    computeMissingSequencesLocked(),
                    computePendingBufferedIdsLocked()
            );
        } finally {
            lock.unlock();
        }
    }

    /**
     * Computes any missing sequence gaps if buffered items remain at batch completion.
     */
    public List<Integer> getMissingSequences() {
        lock.lock();
        try {
            return computeMissingSequencesLocked();
        } finally {
            lock.unlock();
        }
    }

    public List<String> getPendingBufferedTransactionIds() {
        lock.lock();
        try {
            return computePendingBufferedIdsLocked();
        } finally {
            lock.unlock();
        }
    }

    public int getExpectedSequence() {
        lock.lock();
        try {
            return expectedSequence;
        } finally {
            lock.unlock();
        }
    }

    public void reset() {
        lock.lock();
        try {
            buffer.clear();
            resolvedSequences.clear();
            expectedSequence = 1;
        } finally {
            lock.unlock();
        }
    }

    private List<Integer> computeMissingSequencesLocked() {
        if (buffer.isEmpty()) {
            return List.of();
        }
        int maxBuffered = buffer.lastKey();
        List<Integer> missing = new ArrayList<>();
        for (int seq = expectedSequence; seq < maxBuffered; seq++) {
            if (!buffer.containsKey(seq) && !resolvedSequences.contains(seq)) {
                missing.add(seq);
            }
        }
        return missing;
    }

    private List<String> computePendingBufferedIdsLocked() {
        return buffer.values().stream()
                .map(TransactionRequest::transactionId)
                .toList();
    }
}