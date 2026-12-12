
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
 * {@link Float} type.
 */
public class FloatEncoding extends NumberEncoding<Float> {

    private static final long serialVersionUID = 4726406311612739536L;

    private static final int POS_XOR = 0x80000000;
    private static final int NEG_XOR = 0xffffffff;
    private static final int SIGN_BIT = 0x80000000;

    public FloatEncoding(EncodingId encodingId) {
       super(encodingId, Primitive.FLOAT);
    }

    @Override
    public Float read(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        int bits = ByteUtil.readInt(input);
        bits ^= (bits & SIGN_BIT) == 0 ? NEG_XOR : POS_XOR;
        return Float.intBitsToFloat(bits);
    }

    @Override
    public void write(OutputStream output, Float value) throws IOException {
        Preconditions.checkArgument(output != null);
        int bits = Float.floatToIntBits(value);
        bits ^= (bits & SIGN_BIT) != 0 ? NEG_XOR : POS_XOR;
        ByteUtil.writeInt(output, bits);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        input.skipNBytes(4);
    }

    @Override
    public Float validate(Object obj) {
        if (obj instanceof Character)
            return (float)(Character)obj;
        if (obj instanceof Byte || obj instanceof Short || obj instanceof Integer || obj instanceof Long)
            return ((Number)obj).floatValue();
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
        return OptionalInt.of(4);
    }

// Conversion

    @Override
    protected Float convertNumber(Number value) {
        return value.floatValue();
    }
}
