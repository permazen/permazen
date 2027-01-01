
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
import java.time.YearMonth;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link YearMonth} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via two consecutive {@link LongEncoder}-encoded values, the {@linkplain YearMonth#getYear year}
 * followed by the {@linkplain YearMonth#getMonthValue month value}.
 */
public class YearMonthEncoding extends AbstractEncoding<YearMonth> {

    private static final long serialVersionUID = 2773124141026846109L;

    public YearMonthEncoding() {
        super(YearMonth.class);
    }

// Encoding

    @Override
    public YearMonth read(InputStream input) throws IOException {
        try {
            return YearMonth.of(LongEncoder.readInt(input), LongEncoder.readInt(input));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded YearMonth", e);
        }
    }

    @Override
    public void write(OutputStream output, YearMonth yearMonth) throws IOException {
        Preconditions.checkArgument(yearMonth != null, "null yearMonth");
        LongEncoder.write(output, yearMonth.getYear());
        LongEncoder.write(output, yearMonth.getMonthValue());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
        LongEncoder.skip(input);
    }

    @Override
    public YearMonth fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return YearMonth.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid YearMonth", e);
        }
    }

    @Override
    public String toString(YearMonth yearMonth) {
        Preconditions.checkArgument(yearMonth != null, "null yearMonth");
        return yearMonth.toString();
    }

    @Override
    public int compare(YearMonth yearMonth1, YearMonth yearMonth2) {
        return yearMonth1.compareTo(yearMonth2);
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
