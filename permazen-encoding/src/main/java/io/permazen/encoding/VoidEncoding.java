
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.OptionalInt;

import org.dellroad.stuff.java.Primitive;

/**
 * Encoding for {@code void} primitive type.
 *
 * <p>
 * Doesn't support any values.
 */
public class VoidEncoding extends PrimitiveEncoding<Void> {

    private static final long serialVersionUID = -1158051649344218848L;

    public VoidEncoding() {
       super(Primitive.VOID);
    }

    @Override
    public Void read(InputStream input) throws IOException {
        return null;
    }

    @Override
    public void write(OutputStream output, Void value) throws IOException {
    }

    @Override
    public void skip(InputStream input) throws IOException {
    }

    @Override
    protected Void convertNumber(Number value) {
        throw new IllegalArgumentException();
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
        return OptionalInt.of(0);
    }
}
