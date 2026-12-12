
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.primitives.Chars;
import com.google.common.reflect.TypeToken;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;

/**
 * Non-null {@code char[]} array type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * We use the same encoding as {@link StringEncoding}.
 */
public class CharacterArrayEncoding extends ArrayEncoding<char[], Character> {

    private static final long serialVersionUID = 968583366001367828L;

    private final StringEncoding stringType = new StringEncoding();

    @SuppressWarnings("serial")
    public CharacterArrayEncoding() {
        super(new CharacterEncoding(null), new TypeToken<char[]>() { });
    }

    @Override
    public char[] read(InputStream input) throws IOException {
        return this.stringType.read(input).toCharArray();
    }

    @Override
    public void write(OutputStream output, char[] array) throws IOException {
        this.stringType.write(output, new String(array));
    }

    @Override
    public void skip(InputStream input) throws IOException {
        this.stringType.skip(input);
    }

    @Override
    public boolean hasPrefix0x00() {
        return this.stringType.hasPrefix0x00();
    }

    @Override
    public boolean hasPrefix0xff() {
        return this.stringType.hasPrefix0xff();
    }

    @Override
    protected int getArrayLength(char[] array) {
        return array.length;
    }

    @Override
    protected Character getArrayElement(char[] array, int index) {
        return array[index];
    }

    @Override
    protected char[] createArray(List<Character> elements) {
        return Chars.toArray(elements);
    }

// Conversion

    @Override
    public <S> char[] convert(Encoding<S> type, S value) {

        // Special case for String
        if (value instanceof String)
            return ((String)value).toCharArray();

        // Defer to superclass
        return super.convert(type, value);
    }
}
