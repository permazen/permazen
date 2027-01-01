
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
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.OptionalInt;

/**
 * Non-null {@link LocalDate} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding is via a single {@link LongEncoder}-encoded value representing the {@linkplain LocalDate#toEpochDay epoch day}.
 */
public class LocalDateEncoding extends AbstractEncoding<LocalDate> {

    private static final long serialVersionUID = -1245720029314097665L;

    public LocalDateEncoding() {
        super(LocalDate.class);
    }

// Encoding

    @Override
    public LocalDate read(InputStream input) throws IOException {
        try {
            return LocalDate.ofEpochDay(LongEncoder.read(input));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("invalid encoded LocalDate", e);
        }
    }

    @Override
    public void write(OutputStream output, LocalDate localDate) throws IOException {
        Preconditions.checkArgument(localDate != null, "null localDate");
        LongEncoder.write(output, localDate.toEpochDay());
    }

    @Override
    public void skip(InputStream input) throws IOException {
        LongEncoder.skip(input);
    }

    @Override
    public LocalDate fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return LocalDate.parse(string);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid LocalDate", e);
        }
    }

    @Override
    public String toString(LocalDate localDate) {
        Preconditions.checkArgument(localDate != null, "null localDate");
        return localDate.toString();
    }

    @Override
    public int compare(LocalDate localDate1, LocalDate localDate2) {
        return localDate1.compareTo(localDate2);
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
