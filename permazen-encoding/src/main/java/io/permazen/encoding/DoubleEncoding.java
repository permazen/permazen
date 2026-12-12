
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;

import io.permazen.util.ByteUtil;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.OptionalInt;

import org.dellroad.stuff.java.Primitive;

/**
 * {@link Double} type.
 */
public class DoubleEncoding extends NumberEncoding<Double> {

    private static final long serialVersionUID = 7124114664265270273L;

    private static final long POS_XOR = 0x8000000000000000L;
    private static final long NEG_XOR = 0xffffffffffffffffL;
    private static final long SIGN_BIT = 0x8000000000000000L;

    public DoubleEncoding(EncodingId encodingId) {
       super(encodingId, Primitive.DOUBLE);
    }

    @Override
    public Double read(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        long bits = ByteUtil.readLong(input);
        bits ^= (bits & SIGN_BIT) == 0 ? NEG_XOR : POS_XOR;
        return Double.longBitsToDouble(bits);
    }

    @Override
    public void write(OutputStream output, Double value) throws IOException {
        Preconditions.checkArgument(output != null);
        long bits = Double.doubleToLongBits(value);
        bits ^= (bits & SIGN_BIT) != 0 ? NEG_XOR : POS_XOR;
        ByteUtil.writeLong(output, bits);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        input.skipNBytes(8);
    }

    @Override
    public Double validate(Object obj) {
        if (obj instanceof Character)
            return (double)(Character)obj;
        if (obj instanceof Byte || obj instanceof Short
          || obj instanceof Integer || obj instanceof Float || obj instanceof Long)
            return ((Number)obj).doubleValue();
        return super.validate(obj);
    }

    @Override
    public boolean hasPrefix0x00() {
        return true;
    }

    @Override
    public boolean hasPrefix0xff() {
        return true;
    }

    @Override
    public OptionalInt getFixedWidth() {
        return OptionalInt.of(8);
    }

// Conversion

    @Override
    protected Double convertNumber(Number value) {
        return value.doubleValue();
    }
}
