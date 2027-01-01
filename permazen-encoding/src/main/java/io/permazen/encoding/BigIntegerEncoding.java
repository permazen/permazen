
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.LongEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.util.OptionalInt;

/**
 * Non-null {@link BigInteger} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 */
public class BigIntegerEncoding extends AbstractEncoding<BigInteger> {

    private static final long serialVersionUID = -2984648309356838144L;
    private static final int MAX_NUM_BYTES = (Integer.MAX_VALUE / Byte.SIZE) + 1;

    public BigIntegerEncoding() {
        super(BigInteger.class);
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
    public boolean hasPrefix0x00() {
        return false;
    }

    @Override
    public boolean hasPrefix0xff() {
        return false;
    }

    @Override
    public OptionalInt getFixedWidth() {
        return OptionalInt.empty();
    }

    @Override
    public BigInteger read(InputStream input) throws IOException {
        final int sigLen = this.readSigLen(input);
        if (sigLen == 0)
            return BigInteger.ZERO;
        final byte[] bytes = this.readExactlyNBytes(input, Math.abs(sigLen));
        if (((bytes[0] & 0x80) != 0) != (sigLen < 0))
            throw new IllegalArgumentException("invalid encoded BigInteger");
        return new BigInteger(bytes);
    }

    @Override
    public void write(OutputStream output, BigInteger value) throws IOException {
        Preconditions.checkArgument(value != null);
        final int signum = value.signum();
        if (signum == 0) {
            LongEncoder.write(output, 0);
            return;
        }
        final byte[] bytes = value.toByteArray();
        assert bytes.length <= MAX_NUM_BYTES;
        assert ((bytes[0] & 0x80) != 0) == (signum == -1);
        final int sigLen = signum < 0 ? -bytes.length : bytes.length;
        LongEncoder.write(output, sigLen);
        output.write(bytes);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        final int sigLen = this.readSigLen(input);
        if (sigLen == 0)
            return;
        input.skipNBytes(Math.abs(sigLen));
    }

    // Read initial "siglen" value, which equals the length of the byte[] array * signum
    private int readSigLen(InputStream input) throws IOException {
        final long sigLen = LongEncoder.read(input);
        Preconditions.checkArgument(Math.abs(sigLen) <= MAX_NUM_BYTES, "invalid BigInteger sigLen byte");
        return (int)sigLen;
    }

    @Override
    public String toString(BigInteger value) {
        Preconditions.checkArgument(value != null);
        return value.toString();
    }

    @Override
    public BigInteger fromString(String string) {
        Preconditions.checkArgument(string != null);
        return new BigInteger(string);
    }

    @Override
    public int compare(BigInteger value1, BigInteger value2) {
        return value1.compareTo(value2);
    }

    @Override
    public boolean sortsNaturally() {
        return true;
    }
}
