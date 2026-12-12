
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.util.OptionalInt;

/**
 * Non-null {@link InetAddress} type.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 *
 * <p>
 * Binary encoding uses the binary value from {@link java.net.InetAddress#getAddress}, preceded by
 * {@code 0x04} for IPv4 or {@code 0x06} for IPv6.
 */
public class InetAddressEncoding extends AbstractInetAddressEncoding<InetAddress> {

    private static final long serialVersionUID = 3568938922398348273L;

    private static final byte PREFIX_IPV4 = 4;
    private static final byte PREFIX_IPV6 = 6;

    public InetAddressEncoding() {
        super(InetAddress.class, "(" + Inet4AddressEncoding.PATTERN + "|" + Inet6AddressEncoding.PATTERN + ")");
    }

// Encoding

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

    @Override
    public void skip(InputStream input) throws IOException {
        final int numBytesToSkip;
        switch (input.read()) {
        case PREFIX_IPV4:
            numBytesToSkip = Inet4AddressEncoding.LENGTH;
            break;
        case PREFIX_IPV6:
            numBytesToSkip = Inet6AddressEncoding.LENGTH;
            break;
        case -1:
            throw new EOFException();
        default:
            throw new IllegalArgumentException("invalid encoded InetAddress");
        }
        input.skipNBytes(numBytesToSkip);
    }

    @Override
    protected byte[] readAddressBytes(InputStream input) throws IOException {
        switch (input.read()) {
        case PREFIX_IPV4:
            return this.readExactlyNBytes(input, Inet4AddressEncoding.LENGTH);
        case PREFIX_IPV6:
            return this.readExactlyNBytes(input, Inet6AddressEncoding.LENGTH);
        case -1:
            throw new EOFException();
        default:
            throw new IllegalArgumentException("invalid encoded InetAddress");
        }
    }

    @Override
    protected void writeAddressBytes(OutputStream output, byte[] bytes) throws IOException {
        switch (bytes.length) {
        case Inet4AddressEncoding.LENGTH:
            output.write(PREFIX_IPV4);
            break;
        case Inet6AddressEncoding.LENGTH:
            output.write(PREFIX_IPV6);
            break;
        default:
            throw new RuntimeException("internal error");
        }
        output.write(bytes);
    }
}
