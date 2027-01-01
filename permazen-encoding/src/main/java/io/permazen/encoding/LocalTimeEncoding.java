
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
import java.time.LocalTime;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link LocalTime} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via a single {@link LongEncoder}-encoded value representing
 * {@linkplain LocalTime#toNanoOfDay nanoseconds in the day}.
 */
public class LocalTimeEncoding extends AbstractEncoding<LocalTime> {

    private static final long serialVersionUID = -6138317689607411426L;

    public LocalTimeEncoding() {
        super(LocalTime.class);
    }

// Encoding

    @Override
    public LocalTime read(InputStream input) throws IOException {
        try {
            return LocalTime.ofNanoOfDay(LongEncoder.read(input));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded LocalTime", e);
        }
    }

    @Override
    public void write(OutputStream output, LocalTime localTime) throws IOException {
        Preconditions.checkArgument(localTime != null, "null localTime");
        LongEncoder.write(output, localTime.toNanoOfDay());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
    }

    @Override
    public LocalTime fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return LocalTime.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid LocalTime", e);
        }
    }

    @Override
    public String toString(LocalTime localTime) {
        Preconditions.checkArgument(localTime != null, "null localTime");
        return localTime.toString();
    }

    @Override
    public int compare(LocalTime localTime1, LocalTime localTime2) {
        return localTime1.compareTo(localTime2);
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
