
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.util.OptionalInt;

/**
 * Non-null {@link Inet4Address} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding uses the binary value from {@link java.net.InetAddress#getAddress}.
 */
public class Inet4AddressEncoding extends AbstractInetAddressEncoding<Inet4Address> {

    public static final int LENGTH = 4;

    static final String PATTERN = "[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+";

    private static final long serialVersionUID = -1737266234876361236L;

    public Inet4AddressEncoding() {
        super(Inet4Address.class, PATTERN);
    }

    @Override
    public void skip(InputStream input) throws IOException {
        input.skipNBytes(LENGTH);
    }

    @Override
    protected byte[] readAddressBytes(InputStream input) throws IOException {
        return this.readExactlyNBytes(input, LENGTH);
    }

    @Override
    protected void writeAddressBytes(OutputStream output, byte[] bytes) throws IOException {
        output.write(bytes);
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
        return OptionalInt.of(LENGTH);
    }
}
