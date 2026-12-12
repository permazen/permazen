
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;
import com.google.common.primitives.Floats;
import com.google.common.reflect.TypeToken;

import io.permazen.util.ByteData;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Non-null {@code float[]} array type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Array elements are encoded using {@link FloatEncoding}, and the array is terminated by {@code 0x00000000},
 * which is an encoded value that can never be emitted by {@link FloatEncoding}.
 */
public class FloatArrayEncoding extends Base64ArrayEncoding<float[], Float> {

    private static final long serialVersionUID = 2791855034086017414L;

    private static final int NUM_BYTES = 4;
    private static final byte[] END = new byte[NUM_BYTES];

    private final FloatEncoding floatType = new FloatEncoding(null);

    @SuppressWarnings("serial")
    public FloatArrayEncoding() {
        super(new FloatEncoding(null), new TypeToken<float[]>() { });
    }

    @Override
    public float[] read(InputStream input) throws IOException {
        final ArrayList<Float> list = new ArrayList<>();
        while (true) {
            final byte[] next = this.readExactlyNBytes(input, NUM_BYTES);
            if (Arrays.equals(next, END))
                break;
            list.add(this.floatType.read(ByteData.of(next).newReader()));
        }
        return this.createArray(list);
    }

    @Override
    public void write(OutputStream output, float[] array) throws IOException {
        Preconditions.checkArgument(array != null, "null array");
        Preconditions.checkArgument(output != null);
        final int length = this.getArrayLength(array);
        for (int i = 0; i < length; i++)
            this.floatType.write(output, array[i]);
        output.write(END);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        while (true) {
            final byte[] next = this.readExactlyNBytes(input, NUM_BYTES);
            if (Arrays.equals(next, END))
                break;
        }
    }

    @Override
    public boolean hasPrefix0x00() {
        return true;
    }

    @Override
    public boolean hasPrefix0xff() {
        return this.floatType.hasPrefix0xff();
    }

    @Override
    protected int getArrayLength(float[] array) {
        return array.length;
    }

    @Override
    protected Float getArrayElement(float[] array, int index) {
        return array[index];
    }

    @Override
    protected float[] createArray(List<Float> elements) {
        return Floats.toArray(elements);
    }

    @Override
    protected void encode(float[] array, DataOutputStream output) throws IOException {
        for (float value : array)
            output.writeFloat(value);
    }

    @Override
    protected float[] decode(DataInputStream input, int numBytes) throws IOException {
        final float[] array = this.checkDecodeLength(numBytes);
        for (int i = 0; i < array.length; i++)
            array[i] = input.readFloat();
        return array;
    }
}
