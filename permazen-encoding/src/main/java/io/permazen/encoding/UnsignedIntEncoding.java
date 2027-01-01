
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.UnsignedIntEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.OptionalInt;

import org.dellroad.stuff.java.Primitive;

/**
 * Non-null encoding for unsigned {@code int} values in the manner of {@link UnsignedIntEncoder}.
 *
 * <p>
 * This type is internally for encoding various non-negative integer values.
 */
public class UnsignedIntEncoding extends AbstractEncoding<Integer> {

    private static final long serialVersionUID = 4653435311425384497L;

// Constructors

    /**
     * Constructor.
     */
    public UnsignedIntEncoding() {
        super(Integer.class);
    }

// Encoding

    @Override
    public Integer read(InputStream input) throws IOException {
        return UnsignedIntEncoder.read(input);
    }

    @Override
    public void write(OutputStream output, Integer value) throws IOException {
        Preconditions.checkArgument(value != null, "null value");
        UnsignedIntEncoder.write(output, value);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        UnsignedIntEncoder.skip(input);
    }

    @Override
    public String toString(Integer value) {
        Preconditions.checkArgument(value != null, "null value");
        Preconditions.checkArgument(value >= 0, "negative value");
        return String.valueOf(value);
    }

    @Override
    public Integer fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        final int value = Primitive.INTEGER.parseValue(string);
        Preconditions.checkArgument(value >= 0, "negative value");
        return value;
    }

    @Override
    public int compare(Integer value1, Integer value2) {
        return Integer.compare(value1, value2);
    }

    @Override
    public Integer validate(Object obj) {
        final int value = super.validate(obj);
        Preconditions.checkArgument(value >= 0, "negative value");
        return value;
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
