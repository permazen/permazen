
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.OptionalInt;

import org.dellroad.stuff.java.Primitive;

public class BooleanEncoding extends PrimitiveEncoding<Boolean> {

    private static final long serialVersionUID = 5941222137600409101L;

    private static final byte FALSE_VALUE = (byte)0;
    private static final byte TRUE_VALUE = (byte)1;

    public BooleanEncoding(EncodingId encodingId) {
       super(encodingId, Primitive.BOOLEAN);
    }

    @Override
    public Boolean read(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        final int value = input.read();
        switch (value) {
        case FALSE_VALUE:
            return Boolean.FALSE;
        case TRUE_VALUE:
            return Boolean.TRUE;
        case -1:
            throw new EOFException();
        default:
            throw new IllegalArgumentException(String.format("invalid encoded boolean value 0x%02x", value));
        }
    }

    @Override
    public void write(OutputStream output, Boolean value) throws IOException {
        Preconditions.checkArgument(output != null);
        Preconditions.checkArgument(value != null, "null value");
        output.write(value ? TRUE_VALUE : FALSE_VALUE);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        input.skipNBytes(1);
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
        return OptionalInt.of(1);
    }

// Conversion

    @Override
    protected Boolean convertNumber(Number value) {
        return value.doubleValue() != 0;
    }
}
