package com.coindcx.ratelimiter.engine;

import com.coindcx.ratelimiter.model.Dimension;
import org.agrona.concurrent.UnsafeBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;

/**
 * Fully off-heap, lock-free, open-addressing hash map for fixed-window counters.
 *
 * <h3>Why this replaces OffHeapCounterMap</h3>
 * <ul>
 *   <li>Hot-path does <b>zero on-heap allocation</b> after first-seen keys are claimed</li>
 *   <li>No {@code ConcurrentHashMap} lookup – pure off-heap CAS on every increment</li>
 *   <li>Open addressing with linear probing – cache-friendly sequential memory access</li>
 *   <li>FNV-1a 64-bit hashing with avalanche finaliser – negligible collision probability</li>
 * </ul>
 *
 * <h3>Slot layout (16 bytes, 4 slots per cache line)</h3>
 * <pre>
 *   Offset 0:  keyHash  (long)  – 64-bit FNV-1a hash, 0 = empty sentinel
 *   Offset 8:  packed   (long)  – upper 32 bits = windowId, lower 32 = counter
 * </pre>
 *
 * <h3>Concurrency</h3>
 * Slot claiming uses CAS on the keyHash field.  Counter increments and window
 * rollovers are handled in a single CAS on the packed field – no locks anywhere.
 *
 * <h3>Capacity</h3>
 * Rounded up to the next power of 2.  Keep load factor under 50 % for optimal
 * probe distance (avg ≈ 1.5 at 50 %).  Default 1 M slots = 16 MB off-heap.
 */
public class OffHeapFixedWindowMap implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OffHeapFixedWindowMap.class);

    private static final int SLOT_SIZE       = 16;
    private static final int KEY_HASH_OFFSET = 0;
    private static final int PACKED_OFFSET   = 8;

    private final UnsafeBuffer buffer;
    private final int capacity;
    private final int mask;

    // Cold-path metadata: populated once per slot, read only during quota reporting
    private final Dimension[] slotDimensions;
    private final String[]    slotValues;

    public OffHeapFixedWindowMap(int requestedCapacity) {
        this.capacity = nextPowerOf2(Math.max(requestedCapacity, 16));
        this.mask     = capacity - 1;
        this.buffer   = new UnsafeBuffer(ByteBuffer.allocateDirect(capacity * SLOT_SIZE));
        this.slotDimensions = new Dimension[capacity];
        this.slotValues     = new String[capacity];
        log.info("Off-heap fixed-window map: capacity={} slots, {} MB",
                 capacity, (long) capacity * SLOT_SIZE / (1024 * 1024));
    }

    /**
     * Atomically increments the counter for the given dimension+value in the
     * current window.  If the stored windowId differs, the counter resets to 1.
     *
     * <p><b>Hot path – zero allocation after first call per unique key.</b>
     *
     * @return counter value after increment
     */
    public int incrementAndGet(Dimension dim, String value, int windowId) {
        long keyHash = hash(dim.ordinal(), value);
        int  idx     = (int) (keyHash & mask);

        for (int probe = 0; probe < capacity; probe++) {
            int slot       = (idx + probe) & mask;
            int baseOffset = slot * SLOT_SIZE;

            long storedHash = buffer.getLongVolatile(baseOffset + KEY_HASH_OFFSET);

            if (storedHash == 0L) {
                // Empty slot – try to claim
                if (buffer.compareAndSetLong(baseOffset + KEY_HASH_OFFSET, 0L, keyHash)) {
                    slotDimensions[slot] = dim;
                    slotValues[slot]     = value;
                    buffer.putLongOrdered(baseOffset + PACKED_OFFSET, pack(windowId, 1));
                    return 1;
                }
                // Lost the CAS race – re-read and continue probing
                storedHash = buffer.getLongVolatile(baseOffset + KEY_HASH_OFFSET);
            }

            if (storedHash == keyHash) {
                // Our slot – CAS-increment the packed counter
                while (true) {
                    long current       = buffer.getLongVolatile(baseOffset + PACKED_OFFSET);
                    int  storedWindow  = (int) (current >>> 32);
                    int  storedCount   = (int) (current & 0xFFFF_FFFFL);
                    int  newCount      = (storedWindow == windowId) ? storedCount + 1 : 1;
                    long next          = pack(windowId, newCount);
                    if (buffer.compareAndSetLong(baseOffset + PACKED_OFFSET, current, next)) {
                        return newCount;
                    }
                }
            }
            // Hash collision (different key, same initial slot) – continue probing
        }
        throw new IllegalStateException("Off-heap map full (capacity=" + capacity + ")");
    }

    /**
     * Returns the counter value for the given key in the specified window, or 0.
     */
    public int getCount(Dimension dim, String value, int windowId) {
        long keyHash = hash(dim.ordinal(), value);
        int  idx     = (int) (keyHash & mask);

        for (int probe = 0; probe < capacity; probe++) {
            int  slot       = (idx + probe) & mask;
            int  baseOffset = slot * SLOT_SIZE;
            long storedHash = buffer.getLongVolatile(baseOffset + KEY_HASH_OFFSET);

            if (storedHash == 0L) return 0;
            if (storedHash == keyHash) {
                long packed      = buffer.getLongVolatile(baseOffset + PACKED_OFFSET);
                int  storedWindow = (int) (packed >>> 32);
                return (storedWindow == windowId)
                     ? (int) (packed & 0xFFFF_FFFFL)
                     : 0;
            }
        }
        return 0;
    }

    @FunctionalInterface
    public interface ActiveEntryConsumer {
        void accept(Dimension dim, String value, int count);
    }

    /**
     * Scans all slots and invokes the consumer for entries whose windowId
     * matches.  Used for periodic quota-usage reporting (cold path).
     */
    public void forEachActive(int windowId, ActiveEntryConsumer consumer) {
        for (int slot = 0; slot < capacity; slot++) {
            int  baseOffset = slot * SLOT_SIZE;
            long storedHash = buffer.getLongVolatile(baseOffset + KEY_HASH_OFFSET);
            if (storedHash == 0L) continue;

            long packed       = buffer.getLongVolatile(baseOffset + PACKED_OFFSET);
            int  storedWindow = (int) (packed >>> 32);
            if (storedWindow != windowId) continue;

            int count = (int) (packed & 0xFFFF_FFFFL);
            if (count > 0 && slotDimensions[slot] != null) {
                consumer.accept(slotDimensions[slot], slotValues[slot], count);
            }
        }
    }

    /**
     * FNV-1a 64-bit hash with MurmurHash3 avalanche finaliser.
     * Incorporates the dimension ordinal so USER:"alice" ≠ IP:"alice".
     * Returns 0 only when the empty-sentinel must be avoided (maps to 1).
     */
    static long hash(int dimensionOrdinal, CharSequence value) {
        long h = 0xcbf29ce484222325L ^ dimensionOrdinal;
        for (int i = 0, len = value.length(); i < len; i++) {
            h ^= value.charAt(i);
            h *= 0x100000001b3L;
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        h *= 0xc4ceb9fe1a85ec53L;
        h ^= h >>> 33;
        return h == 0 ? 1 : h;
    }

    private static long pack(int windowId, int count) {
        return ((long) windowId << 32) | (count & 0xFFFF_FFFFL);
    }

    private static int nextPowerOf2(int v) {
        return 1 << (32 - Integer.numberOfLeadingZeros(v - 1));
    }

    @Override
    public void close() {
        log.info("Closing off-heap fixed-window map");
    }
}
