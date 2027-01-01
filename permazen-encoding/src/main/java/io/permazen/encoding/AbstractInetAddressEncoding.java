
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.encoding;

import com.google.common.base.Preconditions;
import com.google.common.net.InetAddresses;

import io.permazen.util.ByteData;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * Support superclass for non-null {@link InetAddress} types.
 *
 * <p>
 * Null values are not supported by this class and there is no default value.
 */
abstract class AbstractInetAddressEncoding<T extends InetAddress> extends AbstractEncoding<T> {

    private static final long serialVersionUID = -3778250973615531382L;

    private final Class<T> addrType;
    private final String pattern;

    protected AbstractInetAddressEncoding(Class<T> addrType, String pattern) {
        super(addrType);
        Preconditions.checkArgument(pattern != null);
        this.addrType = addrType;
        this.pattern = pattern;
    }

// Encoding

    @Override
    public T read(InputStream input) throws IOException {
        Preconditions.checkArgument(input != null);
        final byte[] bytes = this.readAddressBytes(input);
        final InetAddress addr;
        try {
            addr = InetAddress.getByAddress(bytes);
        } catch (UnknownHostException e) {
            throw new RuntimeException("unexpected exception", e);
        }
        try {
            return this.addrType.cast(addr);
        } catch (ClassCastException e) {
            throw new IllegalArgumentException("invalid " + this.addrType.getName(), e);
        }
    }

    @Override
    public void write(OutputStream output, T addr) throws IOException {
        Preconditions.checkArgument(output != null);
        Preconditions.checkArgument(addr != null);
        this.writeAddressBytes(output, addr.getAddress());
    }

    /**
     * Read the IP address bytes from the given input stream.
     *
     * @param input input stream
     * @return address bytes
     * @throws EOFException if input is truncated
     * @throws IOException if an I/O error occurs
     * @throws NullPointerException if {@code input} is null
     */
    protected abstract byte[] readAddressBytes(InputStream input) throws IOException;

    /**
     * Write the IP address bytes to the given output stream so that they can later be read back by {@link #readAddressBytes}.
     *
     * @param output output stream
     * @param bytes address bytes
     * @throws IOException if an I/O error occurs
     * @throws NullPointerException if either parameter is null
     */
    protected abstract void writeAddressBytes(OutputStream output, byte[] bytes) throws IOException;

    @Override
    public String toString(T addr) {
        Preconditions.checkArgument(addr != null, "null addr");
        return InetAddresses.toAddrString(addr);
    }

    @Override
    public T fromString(String string) {
        Preconditions.checkArgument(string != null, "null string");
        try {
            return this.addrType.cast(InetAddresses.forString(string));
        } catch (ClassCastException e) {
            throw new IllegalArgumentException(String.format("invalid %s \"%s\"", this.addrType.getSimpleName(), string));
        }
    }

    @Override
    public int compare(T addr1, T addr2) {
        final ByteData bytes1 = ByteData.of(addr1.getAddress());
        final ByteData bytes2 = ByteData.of(addr2.getAddress());
        int diff = Integer.compare(bytes1.size(), bytes2.size());
        if (diff != 0)
            return diff;
        return bytes1.compareTo(bytes2);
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
        return false;
    }
}
