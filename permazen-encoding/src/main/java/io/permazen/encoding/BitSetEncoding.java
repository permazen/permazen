
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.ByteData;
import io.permazen.util.ByteUtil;
import io.permazen.util.UnsignedIntEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.BitSet;
import java.util.OptionalInt;

/**
 * Non-null {@link BitSet} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Instances are ordered as if they were giant unsigned integers, i.e., whichever instance has the highest bit set
 * to one where the other instance has it set to zero is considered bigger. So the empty instance is the smallest possible.
 */
public class BitSetEncoding extends AbstractEncoding<BitSet> {

    private static final long serialVersionUID = -1133774834687234873L;

    public BitSetEncoding() {
        super(BitSet.class);
    }

// Encoding

    @Override
    public boolean supportsNull() {
        return false;
    }

    @Override
    public boolean sortsNullLast() {
        return false;
    }

    @Override
    public boolean sortsNaturally() {
        return false;
    }

    @Override
    public boolean hasPrefix0x00() {
        return true;
    }

    @Override
    public boolean hasPrefix0xff() {
        return false;
    }

    @Override
    public BitSet read(InputStream input) throws IOException {
        final int length = UnsignedIntEncoder.read(input);
        final byte[] bytes = this.readExactlyNBytes(input, length);
        return BitSet.valueOf(this.reverse(bytes));
    }

    @Override
    public void write(OutputStream output, BitSet bitSet) throws IOException {
        Preconditions.checkArgument(bitSet != null);
        final byte[] bytes = bitSet.toByteArray();
        UnsignedIntEncoder.write(output, bytes.length);
        output.write(this.reverse(bytes));
    }

    @Override
    public void skip(InputStream input) throws IOException {
        input.skipNBytes(UnsignedIntEncoder.read(input));
    }

    @Override
    public String toString(BitSet bitSet) {
        Preconditions.checkArgument(bitSet != null, "null bitSet");
        return "[" + ByteUtil.toString(ByteData.of(this.reverse(bitSet.toByteArray()))) + "]";
    }

    @Override
    public BitSet fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        Preconditions.checkArgument(string.matches("\\[([0-9a-f][0-9a-f])*\\]"), "invalid BitSet string");
        return BitSet.valueOf(this.reverse(ByteData.fromHex(string.substring(1, string.length() - 1)).toByteArray()));
    }

    @Override
    public int compare(BitSet bitSet1, BitSet bitSet2) {
        int diff = Integer.compare(bitSet1.length(), bitSet2.length());
        if (diff != 0)
            return diff;
        final long[] longs1 = bitSet1.toLongArray();
        final long[] longs2 = bitSet2.toLongArray();
        assert longs1.length == longs2.length;
        for (int i = longs1.length - 1; i >= 0; i--) {
            if ((diff = Long.compareUnsigned(longs1[i], longs2[i])) != 0)
                return diff;
        }
        return 0;
    }

    @Override
    public OptionalInt getFixedWidth() {
        return OptionalInt.empty();
    }

    private byte[] reverse(byte[] bytes) {
        int inc = 0;
        int dec = bytes.length - 1;
        while (inc < dec) {
            final byte lo = bytes[inc];
            final byte hi = bytes[dec];
            bytes[inc++] = hi;
            bytes[dec--] = lo;
        }
        return bytes;
    }
}
