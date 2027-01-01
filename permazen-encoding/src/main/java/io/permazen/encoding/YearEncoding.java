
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
import java.time.Year;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link Year} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is the {@link LongEncoder}-encoded {@linkplain Year#getValue year value}.
 */
public class YearEncoding extends AbstractEncoding<Year> {

    private static final long serialVersionUID = 6800527893478605289L;

    public YearEncoding() {
        super(Year.class);
    }

// Encoding

    @Override
    public Year read(InputStream input) throws IOException {
        try {
            return Year.of(LongEncoder.readInt(input));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded Year", e);
        }
    }

    @Override
    public void write(OutputStream output, Year year) throws IOException {
        Preconditions.checkArgument(year != null, "null year");
        LongEncoder.write(output, year.getValue());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
    }

    @Override
    public Year fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return Year.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid Year", e);
        }
    }

    @Override
    public String toString(Year year) {
        Preconditions.checkArgument(year != null, "null year");
        int value = year.getValue();
        String sign = "";
        if (value < 0) {
            value = -value;
            sign = "-";
        } else if (value > 9999)
            sign = "+";
        return String.format("%s%04d", sign, value);
    }

    @Override
    public int compare(Year year1, Year year2) {
        return year1.compareTo(year2);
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
