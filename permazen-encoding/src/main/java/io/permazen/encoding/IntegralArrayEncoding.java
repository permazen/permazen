
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;
import com.google.common.reflect.TypeToken;

import io.permazen.util.LongEncoder;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;

/**
 * Support superclass for non-null integral primitive array encodings.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Arrays are encoded as a sequence of numerical values followed by {@code 0x00}, where each value is encoded via
 * {@link LongEncoder}. Note, we take advantage of the fact that {@link LongEncoder} does not emit values starting
 * with {@code 0x00}.
 */
public abstract class IntegralArrayEncoding<T, E extends Number> extends Base64ArrayEncoding<T, E> {

    private static final long serialVersionUID = -5185297639150351646L;

    private static final int END = 0x00;

    @SuppressWarnings("serial")
    protected IntegralArrayEncoding(IntegralEncoding<E> elementEncoding, Class<T> arrayClass) {
        super(elementEncoding, TypeToken.of(arrayClass));
        if (this.elementEncoding.hasPrefix0x00())
            throw new RuntimeException("internal error");
    }

    @Override
    public T read(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        final ArrayList<E> list = new ArrayList<>();
        if (!input.markSupported())
            throw new IOException("mark/reset not supported");
        final IntegralEncoding<E> elementEncoding = this.getIntegralEncoding();
    loop:
        while (true) {
            input.mark(1);
            switch (input.read()) {
            case END:
                break loop;
            case -1:
                throw new EOFException();
            default:
                input.reset();
                list.add(elementEncoding.downCast(LongEncoder.read(input)));
                break;
            }
        }
        return this.createArray(list);
    }

    @Override
    public void write(OutputStream output, T array) throws IOException {
        Preconditions.checkArgument(array != null, "null array");
        Preconditions.checkArgument(output != null);
        final int length = this.getArrayLength(array);
        final IntegralEncoding<E> elementEncoding = this.getIntegralEncoding();
        for (int i = 0; i < length; i++)
            LongEncoder.write(output, elementEncoding.upCast(this.getArrayElement(array, i)));
        output.write(END);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
    loop:
        while (true) {
            final int next = input.read();
            switch (next) {
            case END:
                return;
            case -1:
                throw new EOFException();
            default:
                input.skipNBytes(LongEncoder.decodeLength(next) - 1);
                break;
            }
        }
    }

    @Override
    public boolean hasPrefix0x00() {
        return true;
    }

    @Override
    public boolean hasPrefix0xff() {
        return this.elementEncoding.hasPrefix0xff();
    }

    private IntegralEncoding<E> getIntegralEncoding() {
        return (IntegralEncoding<E>)this.elementEncoding;
    }
}
