// SPDX-License-Identifier: Apache-2.0
package org.mapdb;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

public class DataIOSkipFullyTest {

    /** Fail a stalled implementation immediately instead of relying on timing. */
    private static final class PartialStream extends ByteArrayInputStream {
        private final int limit;
        private boolean waitingForRead;

        PartialStream(byte[] bytes, int limit) {
            super(bytes);
            this.limit = limit;
        }

        @Override
        public synchronized long skip(long n) {
            if (waitingForRead) {
                throw new AssertionError("skip retried without reading after zero progress");
            }
            long skipped = super.skip(Math.min(limit, n));
            waitingForRead = n > 0 && skipped == 0;
            return skipped;
        }

        @Override
        public synchronized int read() {
            waitingForRead = false;
            return super.read();
        }
    }

    @Test
    public void readsWhenSkippingMakesNoProgress() throws IOException {
        PartialStream stream = new PartialStream(new byte[]{0, -1, 7}, 0);
        DataIO.skipFully(stream, 2);
        assertEquals(7, stream.read());
    }

    @Test
    public void reportsEofAfterPartialProgress() {
        PartialStream stream = new PartialStream(new byte[]{0, 1, 2}, 2);
        assertThrows(EOFException.class, () -> DataIO.skipFully(stream, 4));
        assertEquals(-1, stream.read());
    }

    @Test
    public void preservesReadFailure() {
        IOException failure = new IOException("read failed");
        InputStream stream = new InputStream() {
            private int attempts;

            @Override
            public long skip(long n) {
                assertEquals(0, attempts++);
                return 0;
            }

            @Override
            public int read() throws IOException {
                throw failure;
            }
        };
        assertSame(failure, assertThrows(IOException.class, () -> DataIO.skipFully(stream, 1)));
    }

    @Test
    public void acceptsExactEndWithoutAnExtraRead() throws IOException {
        PartialStream stream = new PartialStream(new byte[]{10, 20, 30}, 1);
        DataIO.skipFully(stream, 3);
        assertEquals(-1, stream.read());
    }

    @Test
    public void leavesNonpositiveRequestsAlone() throws IOException {
        PartialStream stream = new PartialStream(new byte[]{42}, 0);
        DataIO.skipFully(stream, 0);
        DataIO.skipFully(stream, -1);
        assertEquals(42, stream.read());
    }

    @Test
    public void neverNarrowsTheRemainingDistance() throws IOException {
        long distance = (long) Integer.MAX_VALUE + 13;
        long[] remaining = {distance};
        InputStream stream = new InputStream() {
            @Override
            public long skip(long n) {
                assertEquals(remaining[0], n);
                long skipped = Math.min(n, Integer.MAX_VALUE);
                remaining[0] -= skipped;
                return skipped;
            }

            @Override
            public int read() {
                throw new AssertionError("unexpected read");
            }
        };
        DataIO.skipFully(stream, distance);
        assertEquals(0L, remaining[0]);
    }

    @Test
    public void preservesTheExactUnreadSuffix() throws IOException {
        Random random = new Random(0x20261228L);
        for (int i = 0; i < 512; i++) {
            byte[] bytes = new byte[random.nextInt(65)];
            random.nextBytes(bytes);
            int count = random.nextInt(bytes.length + 1);
            PartialStream stream = new PartialStream(bytes, random.nextInt(8));
            DataIO.skipFully(stream, count);
            assertEquals(bytes.length - count, stream.available());
            for (int k = count; k < bytes.length; k++) {
                assertEquals(bytes[k] & 255, stream.read());
            }
        }
    }
}
