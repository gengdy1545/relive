package org.relive;

/**
 * Optional caller-side placement for four independent readers. Keep one instance per burst.
 * Supply a stable reader preference for the first point's file after normal dependency waits.
 * The preference need not be current. It never chooses the snapshot or files used for the read.
 * Counts measure assigned points, including duplicates, even after completion.
 */
public final class FileReadAffinity {
    private final int[] assigned = new int[4];

    /** Return one reader number for the entire request. Ranges must use the caller's normal path. */
    public synchronized int assign(Protocol.Read request, int preferredReader) {
        if (preferredReader < 0 || preferredReader >= assigned.length)
            throw new IllegalArgumentException("Expected reader 0..3");
        int points = request.scans().size();
        if (points < 1 || points > 32 || !request.scans().stream().allMatch(Protocol.Scan::point))
            throw new IllegalArgumentException("Expected 1..32 point scans");

        int least = 0;
        for (int i = 1; i < assigned.length; i++)
            if (assigned[i] < assigned[least]) least = i;
        // Keep the differences bounded even if a caller never resets the burst.
        int floor = assigned[least];
        for (int i = 0; i < assigned.length; i++) assigned[i] -= floor;
        int chosen = assigned[preferredReader] + points <= 8 ? preferredReader : least;
        assigned[chosen] += points;
        return chosen;
    }
}
