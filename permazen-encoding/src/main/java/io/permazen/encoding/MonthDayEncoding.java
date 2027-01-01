
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.UnsignedIntEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.DateTimeException;
import java.time.MonthDay;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link MonthDay} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via an {@link UnsignedIntEncoder}-encoded value {@code 32} times the
 * {@linkplain MonthDay#getMonthValue month value}{@code - 1}, plus the {@linkplain MonthDay#getDayOfMonth day of the month}.
 */
public class MonthDayEncoding extends AbstractEncoding<MonthDay> {

    private static final long serialVersionUID = -8813919603844250786L;

    public MonthDayEncoding() {
        super(MonthDay.class);
    }

// Encoding

    @Override
    public MonthDay read(InputStream input) throws IOException {
        final int value = UnsignedIntEncoder.read(input);
        try {
            return MonthDay.of((value >> 5) + 1, (value & 0x1f) + 1);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded MonthDay", e);
        }
    }

    @Override
    public void write(OutputStream output, MonthDay monthDay) throws IOException {
        Preconditions.checkArgument(monthDay != null, "null monthDay");
        final int month = monthDay.getMonthValue();
        final int day = monthDay.getDayOfMonth();
        UnsignedIntEncoder.write(output, ((month - 1) << 5) | (day - 1));
    }

    @Override
    public void skip(InputStream input) throws IOException {
        UnsignedIntEncoder.skip(input);
    }

    @Override
    public MonthDay fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return MonthDay.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid MonthDay", e);
        }
    }

    @Override
    public String toString(MonthDay monthDay) {
        Preconditions.checkArgument(monthDay != null, "null monthDay");
        return monthDay.toString();
    }

    @Override
    public int compare(MonthDay monthDay1, MonthDay monthDay2) {
        return monthDay1.compareTo(monthDay2);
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
        return true;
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
