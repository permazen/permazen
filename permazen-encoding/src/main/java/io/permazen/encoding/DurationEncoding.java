
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.LongEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link Duration} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via two consecutive {@link LongEncoder}-encoded values, {@linkplain Duration#getSeconds seconds}
 * followed by {@linkplain Duration#getNano nanoseconds}.
 */
public class DurationEncoding extends AbstractEncoding<Duration> {

    private static final long serialVersionUID = 969067179729229705L;

    public DurationEncoding() {
        super(Duration.class);
    }

// Encoding

    @Override
    public Duration read(InputStream input) throws IOException {
        try {
            return Duration.ofSeconds(LongEncoder.read(input), LongEncoder.readInt(input));
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("invalid encoded Duration", e);
        }
    }

    @Override
    public void write(OutputStream output, Duration duration) throws IOException {
        Preconditions.checkArgument(duration != null, "null duration");
        LongEncoder.write(output, duration.getSeconds());
        LongEncoder.write(output, duration.getNano());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
        LongEncoder.skip(input);
    }

    @Override
    public Duration fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return Duration.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid Duration", e);
        }
    }

    @Override
    public String toString(Duration duration) {
        Preconditions.checkArgument(duration != null, "null duration");
        return duration.toString();
    }

    @Override
    public int compare(Duration duration1, Duration duration2) {
        return duration1.compareTo(duration2);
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
