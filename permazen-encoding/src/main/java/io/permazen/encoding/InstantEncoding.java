
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.LongEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link Instant} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via two consecutive {@link LongEncoder}-encoded values, {@linkplain Instant#getEpochSecond epoch seconds}
 * followed by {@linkplain Instant#getNano nanoseconds}.
 */
public class InstantEncoding extends AbstractEncoding<Instant> {

    private static final long serialVersionUID = -3907615112193058091L;

    public InstantEncoding() {
        super(Instant.class);
    }

// Encoding

    @Override
    public Instant read(InputStream input) throws IOException {
        try {
            return Instant.ofEpochSecond(LongEncoder.read(input), LongEncoder.readInt(input));
        } catch (DateTimeException | ArithmeticException e) {
            throw new IllegalArgumentException("invalid encoded Instant", e);
        }
    }

    @Override
    public void write(OutputStream output, Instant instant) throws IOException {
        LongEncoder.write(output, instant.getEpochSecond());
        LongEncoder.write(output, instant.getNano());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
        LongEncoder.skip(input);
    }

    @Override
    public Instant fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return Instant.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid Instant", e);
        }
    }

    @Override
    public String toString(Instant instant) {
        Preconditions.checkArgument(instant != null, "null instant");
        return instant.toString();
    }

    @Override
    public int compare(Instant instant1, Instant instant2) {
        return instant1.compareTo(instant2);
    }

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
        return true;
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
}
