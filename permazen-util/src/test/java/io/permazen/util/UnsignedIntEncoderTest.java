
/*
 * Copyright (C) 2015 Archie L. Cobbs. All rights reserved.
 */

package io.permazen.util;

import io.permazen.test.TestSupport;

import java.util.ArrayList;

import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class UnsignedIntEncoderTest extends TestSupport {

    @Test(dataProvider = "randomEncodings")
    public void testRandomUnsignedIntEncoding(String string) {
        final int value = this.decode(string);
        final ByteData encoding = this.encode(value);
        int expectedLength;
        if (value < UnsignedIntEncoder.MIN_MULTI_BYTE_VALUE)
            expectedLength = 1;
        else {
            final int adjusted = value - UnsignedIntEncoder.MIN_MULTI_BYTE_VALUE;
            if (/***/adjusted < 0x00000100)
                expectedLength = 2;
            else if (adjusted < 0x00010000)
                expectedLength = 3;
            else if (adjusted < 0x01000000)
                expectedLength = 4;
            else
                expectedLength = 5;
        }
        Assert.assertEquals(encoding.size(), expectedLength);
        Assert.assertEquals(encoding.size(), UnsignedIntEncoder.encodeLength(value));
        Assert.assertEquals(UnsignedIntEncoder.decodeLength(encoding.byteAt(0)), encoding.size());
        int decoding = this.decode(encoding);
        Assert.assertEquals(decoding, value);
    }

    public void testIllegalUnsignedIntEncodings() {

        try {
            this.decode(new byte[] { (byte)0xff });
            assert false;
        } catch (IllegalArgumentException e) {
            // expected
        }
        try {
            this.decode(new byte[] { (byte)0xfe, (byte)0x80, (byte)0x00, (byte)0x00, (byte)0x00 });
            assert false;
        } catch (IllegalArgumentException e) {
            // expected
        }
    }

    private int decode(String string) {
        int value = 0;
        for (byte b : ByteData.fromHex(string).toByteArray())
            value = (value << 8) | (b & 0xff);
        return value;
    }

    private int decode(byte[] buf) {
        return this.decode(ByteData.of(buf));
    }

    private int decode(ByteData data) {
        return UnsignedIntEncoder.read(data.newReader());
    }

    private ByteData encode(int value) {
        final ByteData.Writer writer = ByteData.newWriter(UnsignedIntEncoder.MAX_ENCODED_LENGTH);
        UnsignedIntEncoder.write(writer, value);
        return writer.toByteData();
    }

    @DataProvider(name = "randomEncodings")
    public String[][] genRandomEncodings() {
        final ArrayList<String[]> values = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            final int maskBytes = this.random.nextInt(4) + 1;
            int value = this.random.nextInt() & 0x7fffffff;
            value &= ~0 >>> (maskBytes * 8);
            values.add(new String[] { String.format("%08x", value) });
        }
        return values.toArray(new String[values.size()][]);
    }

    @Test(dataProvider = "randomValidEncodings")
    public void testTruncation(String string) {
        ByteData data = ByteData.fromHex(string);
        data = data.substring(0, data.size() - 1);
        try {
            UnsignedIntEncoder.skip(data.newReader());
            throw new AssertionError("expected exception for \"" + string + "\"");
        } catch (IndexOutOfBoundsException e) {
            this.log.info("encodings: got expected [" + e + "] for \"" + string + "\"");
        }
    }

    @DataProvider(name = "randomValidEncodings")
    public String[][] genRandomValidEncodings() {
        final ArrayList<String[]> values = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            final int value = this.random.nextInt() & 0x7fffffff;
            final ByteData encoded = UnsignedIntEncoder.encode(value);
            values.add(new String[] { encoded.toHex() });
        }
        return values.toArray(new String[values.size()][]);
    }

    @Test(dataProvider = "invalids")
    public void testInvalid(String hex) {
        try {
            this.decode(ByteData.fromHex(hex));
            throw new AssertionError("expected exception for \"" + hex + "\"");
        } catch (IllegalArgumentException e) {
            this.log.info("invalids: got expected [" + e + "] for \"" + hex + "\"");
        }
    }

    @DataProvider(name = "invalids")
    public String[][] genInvalids() {
        return new String[][] {

            { "fe7fffff05" },
            { "fe7fffff06" },
            { "fe7fffff7f" },
            { "fe7fffff80" },
            { "fe7fffff81" },
            { "fe7ffffff0" },
            { "fe7ffffffe" },
            { "fe7fffffff" },

            { "fe80000000" },
            { "fe8fffffff" },
            { "fe90000000" },
            { "fe9fffffff" },
            { "fea0000000" },
            { "feafffffff" },
            { "feb0000000" },
            { "febfffffff" },
            { "fec0000000" },
            { "fecfffffff" },
            { "fed0000000" },
            { "fedfffffff" },
            { "fee0000000" },
            { "feefffffff" },
            { "fef0000000" },
            { "feffffffff" },

            { "feffffff05" },
            { "feffffff06" },
            { "feffffff7f" },
            { "feffffff80" },
            { "feffffff81" },
            { "fefffffff0" },
            { "fefffffffe" },
            { "feffffffff" },

            { "ff00000000" },
            { "ffffffff00" },
            { "ffffffffff" },
        };
    }

    @Test(dataProvider = "lengths")
    public void testEncodeLength(int value, int expected) {
        final int actual;
        try {
            actual = UnsignedIntEncoder.encodeLength(value);
            if (expected == -1)
                throw new AssertionError("expected exception for " + value);
        } catch (IllegalArgumentException e) {
            if (expected != -1)
                throw e;
            this.log.info("lengths: got expected [" + e + "] for " + value);
            return;
        }
        Assert.assertEquals(actual, expected);
        final ByteData buf = this.encode(value);
        Assert.assertEquals(buf.size(), expected);
    }

    @DataProvider(name = "lengths")
    public Object[][] genLengths() {
        return new Object[][] {

            // Check cutoff values
            {   UnsignedIntEncoder.CUTOFF_VALUES[0],          1 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[1] - 1,      1 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[1],          2 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[2] - 1,      2 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[2],          3 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[3] - 1,      3 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[3],          4 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[4] - 1,      4 },
            {   UnsignedIntEncoder.CUTOFF_VALUES[4],          5 },

            // Check some other values
            {   0x80000000,                                  -1 },
            {   0x800000ff,                                  -1 },
            {   0x8000ffff,                                  -1 },
            {   0x80ffffff,                                  -1 },
            {   0xffffffff,                                  -1 },
            {   -1,                                          -1 },
            {   0,                                            1 },
            {   0x000000ff,                                   2 },
            {   0x0000ffff,                                   3 },
            {   0x00ffffff,                                   4 },
            {   0x7fffffff,                                   5 },
            {   Integer.MAX_VALUE,                            5 },
        };
    }
}
