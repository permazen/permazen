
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
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link LocalDateTime} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via two consecutive {@link LongEncoder}-encoded values, {@linkplain Instant#getEpochSecond epoch seconds}
 * followed by {@linkplain Instant#getNano nanoseconds} of the date/time in {@link ZoneOffset#UTC UTC}.
 */
public class LocalDateTimeEncoding extends AbstractEncoding<LocalDateTime> {

    private static final long serialVersionUID = -3302238853808401737L;

    public LocalDateTimeEncoding() {
        super(LocalDateTime.class);
    }

// Encoding

    @Override
    public LocalDateTime read(InputStream input) throws IOException {
        try {
            return LocalDateTime.ofEpochSecond(LongEncoder.read(input), LongEncoder.readInt(input), ZoneOffset.UTC);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded LocalDateTime", e);
        }
    }

    @Override
    public void write(OutputStream output, LocalDateTime localDateTime) throws IOException {
        Preconditions.checkArgument(localDateTime != null, "null localDateTime");
        final Instant instant = localDateTime.toInstant(ZoneOffset.UTC);
        LongEncoder.write(output, instant.getEpochSecond());
        LongEncoder.write(output, instant.getNano());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
        LongEncoder.skip(input);
    }

    @Override
    public LocalDateTime fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return LocalDateTime.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid LocalDateTime", e);
        }
    }

    @Override
    public String toString(LocalDateTime localDateTime) {
        Preconditions.checkArgument(localDateTime != null, "null localDateTime");
        return localDateTime.toString();
    }

    @Override
    public int compare(LocalDateTime localDateTime1, LocalDateTime localDateTime2) {
        return localDateTime1.compareTo(localDateTime2);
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
